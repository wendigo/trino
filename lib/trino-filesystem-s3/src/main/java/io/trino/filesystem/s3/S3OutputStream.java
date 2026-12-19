/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.filesystem.s3;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.trino.filesystem.DataStreamProvider;
import io.trino.filesystem.FileMayHaveAlreadyExistedException;
import io.trino.filesystem.LinkedBuffer;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.encryption.EncryptionKey;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import jakarta.annotation.Nullable;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.RequestPayer;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.base.Verify.verify;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.filesystem.s3.S3FileSystemConfig.ObjectCannedAcl.getCannedAcl;
import static io.trino.filesystem.s3.S3FileSystemConfig.S3ChecksumAlgorithm.toChecksumAlgorithm;
import static io.trino.filesystem.s3.S3FileSystemConfig.S3SseType.NONE;
import static io.trino.filesystem.s3.S3FileSystemConfig.StorageClassType.toStorageClass;
import static io.trino.filesystem.s3.S3SseCUtils.encoded;
import static io.trino.filesystem.s3.S3SseCUtils.md5Checksum;
import static io.trino.filesystem.s3.S3SseRequestConfigurator.setEncryptionSettings;
import static java.lang.Math.toIntExact;
import static java.net.HttpURLConnection.HTTP_PRECON_FAILED;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.concurrent.CompletableFuture.supplyAsync;
import static software.amazon.awssdk.core.internal.util.Mimetype.MIMETYPE_OCTET_STREAM;

final class S3OutputStream
        extends TrinoOutputStream
{
    private static final int INITIAL_BUFFER_SIZE = toIntExact(DataSize.of(1, MEGABYTE).toBytes());
    private static final int MAXIMUM_BUFFER_SIZE = toIntExact(DataSize.of(8, MEGABYTE).toBytes());

    private final List<CompletedPart> completedParts = new ArrayList<>();
    private final List<CompletableFuture<CompletedPart>> inFlightUploads = new ArrayList<>();
    private final Object memoryLock = new Object();
    @GuardedBy("memoryLock")
    private final LocalMemoryContext memoryContext;
    @GuardedBy("memoryLock")
    private long activeBufferBytes;
    @GuardedBy("memoryLock")
    private long inFlightBytes;
    @GuardedBy("memoryLock")
    private boolean memoryClosed;
    private int lastBufferAllocated;

    private final Executor uploadExecutor;
    private final S3Client client;
    private final S3Location location;
    private final S3Context context;
    private final int partSize;
    private final int maxConcurrentUploads;
    private final RequestPayer requestPayer;
    private final StorageClass storageClass;
    private final ObjectCannedACL cannedAcl;
    private final ChecksumAlgorithm checksumAlgorithm;
    private final Optional<EncryptionKey> key;
    @Nullable // is null on last upload request or after close/abort
    private LinkedBuffer buffer;

    private int currentPartNumber;

    private boolean closed;
    private boolean failed;
    private boolean multipartUploadStarted;
    private boolean multipartUploadAborted;
    private final AtomicBoolean aborted = new AtomicBoolean();
    @Nullable
    private CompletableFuture<String> uploadIdFuture;

    public S3OutputStream(AggregatedMemoryContext memoryContext, Executor uploadExecutor, S3Client client, S3Context context, S3Location location, Optional<EncryptionKey> key)
    {
        this.memoryContext = memoryContext.newLocalMemoryContext(S3OutputStream.class.getSimpleName());
        this.uploadExecutor = requireNonNull(uploadExecutor, "uploadExecutor is null");
        this.client = requireNonNull(client, "client is null");
        this.location = requireNonNull(location, "location is null");
        this.context = requireNonNull(context, "context is null");
        this.partSize = context.partSize();
        this.maxConcurrentUploads = context.streamingMaxConcurrentUploads();
        this.requestPayer = context.requestPayer();
        this.storageClass = toStorageClass(context.storageClass());
        this.cannedAcl = getCannedAcl(context.cannedAcl());
        this.checksumAlgorithm = toChecksumAlgorithm(context.checksumAlgorithm());
        this.key = requireNonNull(key, "key is null");
        this.buffer = new LinkedBuffer(INITIAL_BUFFER_SIZE, MAXIMUM_BUFFER_SIZE);
        updateActiveBufferMemory(buffer.allocated());
        verify(key.isEmpty() || context.s3SseContext().sseType() == NONE, "Encryption key cannot be used with SSE configuration");
    }

    @Override
    public void write(int b)
            throws IOException
    {
        ensureOpen();
        if (buffer.size() >= partSize) {
            flushBuffer(false);
        }
        buffer.write(b);
        updateActiveBufferMemory(buffer.allocated());
        if (buffer.size() >= partSize) {
            flushBuffer(false);
        }
    }

    @Override
    public void write(byte[] bytes, int offset, int length)
            throws IOException
    {
        requireNonNull(bytes);
        checkFromIndexSize(offset, length, bytes.length);
        ensureOpen();

        // make sure we don't exceed the part size
        while (length > 0) {
            int capacity = partSize - buffer.size();
            if (capacity >= length) {
                buffer.write(bytes, offset, length);
                updateActiveBufferMemory(buffer.allocated());
                break;
            }
            if (capacity > 0) {
                buffer.write(bytes, offset, capacity);
                updateActiveBufferMemory(buffer.allocated());
            }
            flushBuffer(false);
            offset += capacity;
            length -= capacity;
        }
    }

    @Override
    public void flush()
            throws IOException
    {
        ensureOpen();
        flushBuffer(false);
    }

    @Override
    public void close()
            throws IOException
    {
        if (closed) {
            return;
        }
        closed = true;

        if (failed) {
            buffer = null;
            try {
                awaitInFlightUploadsForAbort();
                abortUpload();
                return;
            }
            catch (SdkException e) {
                throw new IOException(e);
            }
            finally {
                closeMemoryContext();
            }
        }

        try {
            flushBuffer(true);
            drainUploads(true);
        }
        catch (IOException | RuntimeException e) {
            failed = true;
            abortInFlightAndUploadSuppressed(e);
            throw e;
        }
        finally {
            buffer = null;
            closeMemoryContext();
        }

        try {
            resolveUploadId().ifPresent(this::finishUpload);
        }
        catch (SdkException e) {
            abortUploadSuppressed(e);
            // when `location` already exists, the operation will fail with `412 Precondition Failed`
            if (e instanceof S3Exception s3Exception && s3Exception.statusCode() == HTTP_PRECON_FAILED) {
                throw new FileAlreadyExistsException(location.toString());
            }
            throw new IOException(e);
        }
        catch (RuntimeException e) {
            abortUploadSuppressed(e);
            throw e;
        }
    }

    @Override
    public void abort()
            throws IOException
    {
        if (closed) {
            return;
        }
        closed = true;
        buffer = null;

        // parts are not visible until the upload completes, so aborting the upload discards them
        try {
            awaitInFlightUploadsForAbort();
        }
        finally {
            closeMemoryContext();
        }

        try {
            abortUpload();
        }
        catch (SdkException e) {
            throw new IOException(e);
        }
    }

    private void ensureOpen()
            throws IOException
    {
        if (closed) {
            throw new IOException("Output stream closed: " + location);
        }
        if (failed) {
            throw new IOException("Output stream failed: " + location);
        }
    }

    private void flushBuffer(boolean finished)
            throws IOException
    {
        // skip multipart upload if there would only be one part
        if (finished && !multipartUploadStarted) {
            try {
                putObject(
                        client,
                        context,
                        location,
                        key,
                        false,
                        buffer);
                buffer = null;
                updateActiveBufferMemory(0);
                return;
            }
            catch (Throwable e) {
                failed = true;
                throw e;
            }
        }

        // the multipart upload API only allows the last part to be smaller than 5MB
        if ((buffer.size() >= partSize) || (finished && (buffer.size() > 0))) {
            try {
                waitForAvailableSlot();
            }
            catch (IOException | RuntimeException e) {
                failed = true;
                abortInFlightAndUploadSuppressed(e);
                throw e;
            }

            if (uploadIdFuture == null) {
                try {
                    uploadIdFuture = supplyAsync(this::createMultipartUpload, uploadExecutor);
                }
                catch (Throwable t) {
                    failed = true;
                    throw t;
                }
            }

            multipartUploadStarted = true;
            int partNumber = ++currentPartNumber;
            LinkedBuffer partBuffer = buffer;
            int partAllocated = partBuffer.allocated();
            LinkedBuffer nextBuffer = finished ? null : partBuffer.startNextPart();
            buffer = nextBuffer;
            int nextAllocated = nextBuffer == null ? 0 : nextBuffer.allocated();
            lastBufferAllocated = nextAllocated;
            synchronized (memoryLock) {
                inFlightBytes += partAllocated;
                activeBufferBytes = nextAllocated;
                updateMemoryLocked();
            }

            AtomicBoolean released = new AtomicBoolean();
            Runnable releaseMemory = () -> {
                if (released.compareAndSet(false, true)) {
                    releaseInFlightBytes(partAllocated);
                }
            };

            CompletableFuture<CompletedPart> partFuture;
            try {
                // Chain uploadPart onto uploadIdFuture so parts 1..N never occupy executor threads while
                // createMultipartUpload is in flight and start concurrently as soon as uploadId is ready.
                partFuture = uploadIdFuture.thenApplyAsync(
                        uploadId -> {
                            try {
                                if (aborted.get()) {
                                    throw new CancellationException("Upload aborted");
                                }
                                return uploadPart(uploadId, partNumber, partBuffer);
                            }
                            finally {
                                releaseMemory.run();
                            }
                        },
                        uploadExecutor);
            }
            catch (Throwable t) {
                releaseMemory.run();
                failed = true;
                abortInFlightAndUploadSuppressed(t);
                throw t;
            }

            partFuture = partFuture.whenComplete((_, throwable) -> {
                if (throwable != null) {
                    releaseMemory.run();
                }
            });

            inFlightUploads.add(partFuture);
        }
    }

    private void waitForAvailableSlot()
            throws IOException
    {
        drainUploads(false);
        while (inFlightUploads.size() >= maxConcurrentUploads) {
            try {
                if (inFlightUploads.size() == 1) {
                    inFlightUploads.getFirst().get();
                }
                else {
                    CompletableFuture.anyOf(inFlightUploads.toArray(CompletableFuture[]::new)).get();
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException();
            }
            catch (ExecutionException | CancellationException e) {
                // Handled uniformly when draining completed uploads below
            }
            drainUploads(false);
        }
    }

    @VisibleForTesting
    void drainUploads(boolean waitForAll)
            throws IOException
    {
        IOException failure = null;
        boolean interrupted = false;
        Iterator<CompletableFuture<CompletedPart>> iterator = inFlightUploads.iterator();
        while (iterator.hasNext()) {
            CompletableFuture<CompletedPart> future = iterator.next();
            if (!waitForAll && !future.isDone()) {
                continue;
            }
            iterator.remove();
            if (interrupted) {
                awaitUninterruptibly(future);
                continue;
            }
            try {
                completedParts.add(future.get());
            }
            catch (InterruptedException e) {
                interrupted = true;
                aborted.set(true);
                failure = combineFailure(failure, new InterruptedIOException());
                awaitUninterruptibly(future);
            }
            catch (ExecutionException e) {
                aborted.set(true);
                if (!(e.getCause() instanceof CancellationException) || failure == null) {
                    failure = combineFailure(failure, new IOException("Streaming upload failed", e));
                }
            }
            catch (CancellationException e) {
                aborted.set(true);
                if (failure == null) {
                    failure = new IOException("Streaming upload cancelled", e);
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void awaitInFlightUploadsForAbort()
    {
        aborted.set(true);
        boolean interrupted = Thread.interrupted();
        try {
            for (CompletableFuture<CompletedPart> future : inFlightUploads) {
                awaitUninterruptibly(future);
            }
            inFlightUploads.clear();
            if (uploadIdFuture != null) {
                awaitUninterruptibly(uploadIdFuture);
            }
        }
        finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void awaitUninterruptibly(CompletableFuture<?> future)
    {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    future.get();
                    return;
                }
                catch (InterruptedException e) {
                    interrupted = true;
                }
                catch (ExecutionException | CancellationException e) {
                    return;
                }
            }
        }
        finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private String createMultipartUpload()
    {
        if (aborted.get()) {
            throw new CancellationException("Upload aborted");
        }
        CreateMultipartUploadRequest request = CreateMultipartUploadRequest.builder()
                .overrideConfiguration(context::applyCredentialProviderOverride)
                .acl(cannedAcl)
                .requestPayer(requestPayer)
                .bucket(location.bucket())
                .key(location.key())
                .storageClass(storageClass)
                .checksumAlgorithm(checksumAlgorithm)
                .applyMutation(builder ->
                        key.ifPresentOrElse(
                                encryption -> builder.sseCustomerKey(encoded(encryption))
                                        .sseCustomerAlgorithm(encryption.algorithm())
                                        .sseCustomerKeyMD5(md5Checksum(encryption)),
                                () -> setEncryptionSettings(builder, context.s3SseContext())))
                .build();

        return client.createMultipartUpload(request).uploadId();
    }

    private CompletedPart uploadPart(String uploadId, int partNumber, DataStreamProvider dataStreamProvider)
    {
        UploadPartRequest request = UploadPartRequest.builder()
                .overrideConfiguration(context::applyCredentialProviderOverride)
                .requestPayer(requestPayer)
                .bucket(location.bucket())
                .key(location.key())
                .contentLength((long) dataStreamProvider.size())
                .uploadId(uploadId)
                .partNumber(partNumber)
                .checksumAlgorithm(checksumAlgorithm)
                .applyMutation(builder ->
                        key.ifPresentOrElse(
                                encryption -> builder.sseCustomerKey(encoded(encryption))
                                        .sseCustomerAlgorithm(encryption.algorithm())
                                        .sseCustomerKeyMD5(md5Checksum(encryption)),
                                () -> setEncryptionSettings(builder, context.s3SseContext())))
                .build();

        UploadPartResponse response = client.uploadPart(request, RequestBody.fromContentProvider(dataStreamProvider::takeInputStream, dataStreamProvider.size(), MIMETYPE_OCTET_STREAM));

        CompletedPart.Builder partBuilder = CompletedPart.builder()
                .partNumber(partNumber)
                .eTag(response.eTag());
        // completing an upload created with a checksum algorithm requires the checksum of each part
        switch (context.checksumAlgorithm()) {
            case DEFAULT -> {}
            case CRC32 -> partBuilder.checksumCRC32(response.checksumCRC32());
            case CRC32C -> partBuilder.checksumCRC32C(response.checksumCRC32C());
            case SHA1 -> partBuilder.checksumSHA1(response.checksumSHA1());
            case SHA256 -> partBuilder.checksumSHA256(response.checksumSHA256());
        }
        return partBuilder.build();
    }

    private void finishUpload(String uploadId)
    {
        completedParts.sort(Comparator.comparingInt(CompletedPart::partNumber));
        verify(completedParts.size() == currentPartNumber, "Expected %s completed parts, got %s", currentPartNumber, completedParts.size());

        CompleteMultipartUploadRequest request = CompleteMultipartUploadRequest.builder()
                .overrideConfiguration(context::applyCredentialProviderOverride)
                .requestPayer(requestPayer)
                .bucket(location.bucket())
                .key(location.key())
                .uploadId(uploadId)
                .multipartUpload(x -> x.parts(completedParts))
                .applyMutation(builder -> key.ifPresentOrElse(
                        encryption -> builder.sseCustomerKey(encoded(encryption))
                                .sseCustomerAlgorithm(encryption.algorithm())
                                .sseCustomerKeyMD5(md5Checksum(encryption)),
                        () -> setEncryptionSettings(builder, context.s3SseContext())))
                .build();

        client.completeMultipartUpload(request);
    }

    private Optional<String> resolveUploadId()
    {
        if (uploadIdFuture == null || !uploadIdFuture.isDone() || uploadIdFuture.isCompletedExceptionally() || uploadIdFuture.isCancelled()) {
            return Optional.empty();
        }
        return Optional.of(uploadIdFuture.join());
    }

    private void abortUpload()
    {
        if (multipartUploadAborted) {
            return;
        }
        multipartUploadAborted = true;
        resolveUploadId().map(id -> AbortMultipartUploadRequest.builder()
                        .overrideConfiguration(context::applyCredentialProviderOverride)
                        .requestPayer(requestPayer)
                        .bucket(location.bucket())
                        .key(location.key())
                        .uploadId(id)
                        .build())
                .ifPresent(client::abortMultipartUpload);
    }

    private void abortInFlightAndUploadSuppressed(Throwable throwable)
    {
        awaitInFlightUploadsForAbort();
        abortUploadSuppressed(throwable);
    }

    @SuppressWarnings("ObjectEquality")
    private void abortUploadSuppressed(Throwable throwable)
    {
        try {
            abortUpload();
        }
        catch (Throwable t) {
            if (throwable != t) {
                throwable.addSuppressed(t);
            }
        }
    }

    private void updateActiveBufferMemory(int allocatedBytes)
    {
        if (allocatedBytes == lastBufferAllocated) {
            return;
        }
        lastBufferAllocated = allocatedBytes;
        synchronized (memoryLock) {
            activeBufferBytes = allocatedBytes;
            updateMemoryLocked();
        }
    }

    private void releaseInFlightBytes(int partAllocated)
    {
        synchronized (memoryLock) {
            inFlightBytes -= partAllocated;
            verify(inFlightBytes >= 0, "inFlightBytes became negative: %s", inFlightBytes);
            updateMemoryLocked();
        }
    }

    private void closeMemoryContext()
    {
        synchronized (memoryLock) {
            if (memoryClosed) {
                return;
            }
            memoryClosed = true;
            activeBufferBytes = 0;
            inFlightBytes = 0;
            memoryContext.close();
        }
    }

    @GuardedBy("memoryLock")
    private void updateMemoryLocked()
    {
        if (!memoryClosed) {
            memoryContext.setBytes(activeBufferBytes + inFlightBytes);
        }
    }

    @SuppressWarnings("ObjectEquality")
    private static IOException combineFailure(@Nullable IOException existing, IOException next)
    {
        if (existing == null) {
            return next;
        }
        if (existing != next) {
            existing.addSuppressed(next);
        }
        return existing;
    }

    static void putObject(
            S3Client client,
            S3Context context,
            S3Location location,
            Optional<EncryptionKey> key,
            boolean exclusiveCreate,
            DataStreamProvider dataStreamProvider)
            throws IOException
    {
        PutObjectRequest request = PutObjectRequest.builder()
                .overrideConfiguration(context::applyCredentialProviderOverride)
                .acl(getCannedAcl(context.cannedAcl()))
                .requestPayer(context.requestPayer())
                .bucket(location.bucket())
                .key(location.key())
                .storageClass(toStorageClass(context.storageClass()))
                .checksumAlgorithm(toChecksumAlgorithm(context.checksumAlgorithm()))
                .contentLength((long) dataStreamProvider.size())
                .applyMutation(builder -> {
                    if (exclusiveCreate) {
                        builder.ifNoneMatch("*");
                    }
                    key.ifPresent(encryption -> {
                        builder.sseCustomerKey(encoded(encryption));
                        builder.sseCustomerAlgorithm(encryption.algorithm());
                        builder.sseCustomerKeyMD5(md5Checksum(encryption));
                    });
                    setEncryptionSettings(builder, context.s3SseContext());
                })
                .build();

        try {
            client.putObject(request, RequestBody.fromContentProvider(dataStreamProvider::takeInputStream, dataStreamProvider.size(), MIMETYPE_OCTET_STREAM));
        }
        catch (SdkException putObjectException) {
            // When `location` already exists, the operation will fail with `412 Precondition Failed`
            // This is possible when
            // - object already existed
            // - object was created by us in a request, but then client side retry logic retried the request
            boolean objectAlreadyExists = putObjectException instanceof S3Exception s3Exception &&
                    s3Exception.statusCode() == HTTP_PRECON_FAILED;
            if (objectAlreadyExists) {
                if (exclusiveCreate && requireNonNullElse(putObjectException.numAttempts(), 0) > 1) {
                    // The object might have been created by a previous attempt of AWS SDK's implicit retries
                    // Signal the uncertainty to the caller.
                    throw new FileMayHaveAlreadyExistedException("Put failed for bucket [%s] key [%s] but provenance could not be verified".formatted(location.bucket(), location.key()), putObjectException);
                }
                throw new FileAlreadyExistsException(location.toString());
            }
            throw new IOException("Put failed for bucket [%s] key [%s]: %s".formatted(location.bucket(), location.key(), putObjectException), putObjectException);
        }
    }

    record ByteArrayStreamProvider(byte[] data)
            implements DataStreamProvider
    {
        @Override
        public List<ByteBuffer> takeByteBuffers()
        {
            return ImmutableList.of(ByteBuffer.wrap(data));
        }

        @Override
        public int allocated()
        {
            return data.length;
        }

        @Override
        public int size()
        {
            return data.length;
        }
    }
}
