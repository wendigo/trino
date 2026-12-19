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

import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.encryption.EncryptionKey;
import io.trino.filesystem.s3.S3Context.S3SseContext;
import io.trino.filesystem.s3.S3FileSystemConfig.ObjectCannedAcl;
import io.trino.filesystem.s3.S3FileSystemConfig.S3ChecksumAlgorithm;
import io.trino.filesystem.s3.S3FileSystemConfig.S3SseType;
import io.trino.filesystem.s3.S3FileSystemConfig.StorageClassType;
import io.trino.memory.context.AggregatedMemoryContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.RequestPayer;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileAlreadyExistsException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.filesystem.encryption.EncryptionKey.randomAes256;
import static io.trino.filesystem.s3.S3FileSystemConfig.S3ChecksumAlgorithm.toChecksumAlgorithm;
import static io.trino.filesystem.s3.S3SseCUtils.encoded;
import static io.trino.filesystem.s3.S3SseCUtils.md5Checksum;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static java.lang.Math.toIntExact;
import static java.net.HttpURLConnection.HTTP_PRECON_FAILED;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestS3OutputStream
{
    private static final int PART_SIZE = toIntExact(DataSize.of(5, MEGABYTE).toBytes());
    private static final S3Location LOCATION = new S3Location(Location.of("s3://bucket/path/file.parquet"));

    @Test
    void testSmallAndExactPartSizePutObject()
            throws Exception
    {
        for (int size : new int[] {0, 123, PART_SIZE}) {
            FakeS3Client client = new FakeS3Client();
            AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
            ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
            try {
                byte[] data = sequentialBytes(size);
                try (S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty())) {
                    assertThat(memoryContext.getBytes()).isGreaterThan(0);
                    out.write(data);
                }

                assertThat(memoryContext.getBytes()).isZero();
                assertThat(client.putObjectCount()).isEqualTo(1);
                assertThat(client.createMultipartCount()).isZero();
                assertThat(client.uploadPartRequests()).isEmpty();
                assertThat(client.completeRequest()).isNull();
                assertThat(client.putObjectData()).isEqualTo(data);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void testExactPartSizeWithFlushCompletesSinglePartMultipart()
            throws Exception
    {
        FakeS3Client client = new FakeS3Client();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            byte[] data = sequentialBytes(PART_SIZE);
            try (S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty())) {
                out.write(data);
                out.flush();
            }

            assertThat(memoryContext.getBytes()).isZero();
            assertThat(client.putObjectCount()).isZero();
            assertThat(client.createMultipartCount()).isEqualTo(1);
            assertThat(client.completeRequest().multipartUpload().parts())
                    .extracting(CompletedPart::partNumber)
                    .containsExactly(1);
            assertThat(client.assembledMultipartData()).isEqualTo(data);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testExactPartSizeFollowedBySingleByte()
            throws Exception
    {
        FakeS3Client client = new FakeS3Client();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            byte[] firstPart = sequentialBytes(PART_SIZE);
            try (S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty())) {
                out.write(firstPart);
                out.write(42);
            }

            assertThat(memoryContext.getBytes()).isZero();
            assertThat(client.createMultipartCount()).isEqualTo(1);
            assertThat(client.completeRequest().multipartUpload().parts())
                    .extracting(CompletedPart::partNumber)
                    .containsExactly(1, 2);
            byte[] expected = new byte[PART_SIZE + 1];
            System.arraycopy(firstPart, 0, expected, 0, PART_SIZE);
            expected[PART_SIZE] = 42;
            assertThat(client.assembledMultipartData()).isEqualTo(expected);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testOutOfOrderPartCompletionSortsCompletedParts()
            throws Exception
    {
        CountDownLatch part1Started = new CountDownLatch(1);
        CountDownLatch part2Started = new CountDownLatch(1);
        CountDownLatch part3Started = new CountDownLatch(1);
        CountDownLatch releasePart2 = new CountDownLatch(1);
        CountDownLatch releasePart1 = new CountDownLatch(1);

        FakeS3Client client = new FakeS3Client();
        client.setOnUploadPart(request -> {
            int partNumber = request.partNumber();
            if (partNumber == 1) {
                part1Started.countDown();
                awaitLatch(releasePart1);
            }
            else if (partNumber == 2) {
                part2Started.countDown();
                awaitLatch(releasePart2);
            }
            else if (partNumber == 3) {
                part3Started.countDown();
            }
            return defaultUploadPartResponse(request);
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            byte[] data = sequentialBytes(PART_SIZE * 2 + 1024);
            S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(3), LOCATION, Optional.empty());
            out.write(data);

            Future<?> closeFuture = executor.submit(() -> {
                out.close();
                return null;
            });

            // All 3 parts should be uploaded concurrently once uploadId is ready
            assertThat(part1Started.await(5, SECONDS)).isTrue();
            assertThat(part2Started.await(5, SECONDS)).isTrue();
            assertThat(part3Started.await(5, SECONDS)).isTrue();
            assertThat(client.maxConcurrentUploadParts()).isEqualTo(3);

            // Part 3 finishes first, then part 2, then part 1
            releasePart2.countDown();
            releasePart1.countDown();
            closeFuture.get(5, SECONDS);

            assertThat(memoryContext.getBytes()).isZero();
            assertThat(client.createMultipartCount()).isEqualTo(1);
            assertThat(client.completeRequest().multipartUpload().parts())
                    .extracting(CompletedPart::partNumber)
                    .containsExactly(1, 2, 3);
            assertThat(client.assembledMultipartData()).isEqualTo(data);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testConcurrencyBoundAndNoHeadOfLineBlocking()
            throws Exception
    {
        CountDownLatch part1Started = new CountDownLatch(1);
        CountDownLatch part2Started = new CountDownLatch(1);
        CountDownLatch part3Started = new CountDownLatch(1);
        CountDownLatch releasePart1 = new CountDownLatch(1);
        CountDownLatch releasePart2 = new CountDownLatch(1);

        FakeS3Client client = new FakeS3Client();
        client.setOnUploadPart(request -> {
            if (request.partNumber() == 1) {
                part1Started.countDown();
                awaitLatch(releasePart1);
            }
            else if (request.partNumber() == 2) {
                part2Started.countDown();
                awaitLatch(releasePart2);
            }
            else if (request.partNumber() == 3) {
                part3Started.countDown();
            }
            return defaultUploadPartResponse(request);
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            byte[] partData = sequentialBytes(PART_SIZE);
            S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty());

            // Write 2 parts + 1 byte to trigger flushes of part 1 and part 2
            out.write(partData);
            out.flush();
            out.write(partData);
            out.flush();

            assertThat(part1Started.await(5, SECONDS)).isTrue();
            assertThat(part2Started.await(5, SECONDS)).isTrue();

            // Writing part 3 should block because concurrency limit is 2
            Future<?> writePart3 = executor.submit(() -> {
                out.write(partData);
                out.flush();
                return null;
            });

            // Part 3 must not start while parts 1 and 2 are both in flight
            assertThat(part3Started.await(150, MILLISECONDS)).isFalse();
            assertThat(client.maxConcurrentUploadParts()).isEqualTo(2);

            // Release part 2 while part 1 is STILL blocked: part 3 must start immediately (no head-of-line blocking)
            releasePart2.countDown();
            assertThat(part3Started.await(5, SECONDS)).isTrue();
            writePart3.get(5, SECONDS);
            assertThat(client.maxConcurrentUploadParts()).isEqualTo(2);

            // Now release part 1 and close cleanly
            releasePart1.countDown();
            out.close();

            assertThat(memoryContext.getBytes()).isZero();
            assertThat(client.createMultipartCount()).isEqualTo(1);
            assertThat(client.completeRequest().multipartUpload().parts())
                    .extracting(CompletedPart::partNumber)
                    .containsExactly(1, 2, 3);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testMemoryAccountingTracksConcurrentInFlightAndReleasesEarly()
            throws Exception
    {
        CountDownLatch part1Started = new CountDownLatch(1);
        CountDownLatch part2Started = new CountDownLatch(1);
        CountDownLatch releasePart1 = new CountDownLatch(1);
        CountDownLatch releasePart2 = new CountDownLatch(1);

        FakeS3Client client = new FakeS3Client();
        client.setOnUploadPart(request -> {
            if (request.partNumber() == 1) {
                part1Started.countDown();
                awaitLatch(releasePart1);
            }
            else if (request.partNumber() == 2) {
                part2Started.countDown();
                awaitLatch(releasePart2);
            }
            return defaultUploadPartResponse(request);
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            byte[] partData = sequentialBytes(PART_SIZE);
            S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty());

            // Part 1: LinkedBuffer grows 1MB + 2MB + 4MB = 7MB allocated for a 5MB part
            out.write(partData);
            long part1Allocated = memoryContext.getBytes();
            assertThat(part1Allocated).isEqualTo(DataSize.of(7, MEGABYTE).toBytes());

            // Flushing part 1 keeps 7MB in flight and allocates next part's initial 4MB chunk
            out.flush();
            assertThat(part1Started.await(5, SECONDS)).isTrue();
            long afterPart1Flush = memoryContext.getBytes();
            assertThat(afterPart1Flush).isEqualTo(DataSize.of(11, MEGABYTE).toBytes());

            // Writing part 2 allocates 4MB + 8MB = 12MB for active buffer + 7MB in flight = 19MB
            out.write(partData);
            long beforePart2Flush = memoryContext.getBytes();
            assertThat(beforePart2Flush).isEqualTo(DataSize.of(19, MEGABYTE).toBytes());

            // Flushing part 2 keeps 7MB + 12MB = 19MB in flight + 8MB active buffer = 27MB peak
            out.flush();
            assertThat(part2Started.await(5, SECONDS)).isTrue();
            assertThat(memoryContext.getBytes()).isEqualTo(DataSize.of(27, MEGABYTE).toBytes());

            // Releasing part 1 must drop memory by 7MB immediately in the background, before close() or next flush
            releasePart1.countDown();
            long deadline = System.nanoTime() + SECONDS.toNanos(5);
            while (memoryContext.getBytes() != DataSize.of(20, MEGABYTE).toBytes() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(memoryContext.getBytes()).isEqualTo(DataSize.of(20, MEGABYTE).toBytes());

            // Releasing part 2 drops memory by 12MB down to only the 8MB active buffer
            releasePart2.countDown();
            deadline = System.nanoTime() + SECONDS.toNanos(5);
            while (memoryContext.getBytes() != DataSize.of(8, MEGABYTE).toBytes() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(memoryContext.getBytes()).isEqualTo(DataSize.of(8, MEGABYTE).toBytes());

            out.close();
            assertThat(memoryContext.getBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testFailureInCreateMultipartUploadDoesNotAbortAndReleasesMemory()
            throws Exception
    {
        FakeS3Client client = new FakeS3Client();
        client.setOnCreateMultipartUpload(_ -> {
            throw SdkClientException.create("create multipart failed");
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty());
            out.write(sequentialBytes(PART_SIZE));
            out.flush();

            assertThatThrownBy(out::close)
                    .isInstanceOf(IOException.class)
                    .hasMessage("Streaming upload failed");

            assertThat(memoryContext.getBytes()).isZero();
            assertThat(client.uploadPartRequests()).isEmpty();
            assertThat(client.abortCount()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testFailureInPart1WhilePart2InFlightAbortsCleanlyOnce()
            throws Exception
    {
        CountDownLatch part2Started = new CountDownLatch(1);
        CountDownLatch releasePart2 = new CountDownLatch(1);
        CountDownLatch part2Finished = new CountDownLatch(1);

        FakeS3Client client = new FakeS3Client();
        client.setOnUploadPart(request -> {
            if (request.partNumber() == 1) {
                awaitLatch(part2Started);
                throw SdkClientException.create("part 1 boom");
            }
            part2Started.countDown();
            try {
                awaitLatch(releasePart2);
                return defaultUploadPartResponse(request);
            }
            finally {
                part2Finished.countDown();
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            byte[] partData = sequentialBytes(PART_SIZE);
            S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty());
            out.write(partData);
            out.flush();
            out.write(partData);
            out.flush();
            assertThat(part2Started.await(5, SECONDS)).isTrue();

            // Trigger close() which awaits both part 1 (failed) and part 2 (still running)
            Future<?> closeFuture = executor.submit(() -> {
                assertThatThrownBy(out::close)
                        .isInstanceOf(IOException.class)
                        .hasMessage("Streaming upload failed");
                return null;
            });

            // Abort must not run before part 2 finishes
            Thread.sleep(100);
            assertThat(client.abortCount()).isZero();

            releasePart2.countDown();
            closeFuture.get(5, SECONDS);

            assertThat(part2Finished.getCount()).isZero();
            assertThat(client.abortCount()).isEqualTo(1);
            assertThat(client.completeRequest()).isNull();
            assertThat(memoryContext.getBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testFailureInLastPartOnCloseAbortsOnce()
            throws Exception
    {
        FakeS3Client client = new FakeS3Client();
        client.setOnUploadPart(request -> {
            if (request.partNumber() == 2) {
                throw SdkClientException.create("part 2 boom");
            }
            return defaultUploadPartResponse(request);
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty());
            out.write(sequentialBytes(PART_SIZE + 512));

            assertThatThrownBy(out::close)
                    .isInstanceOf(IOException.class)
                    .hasMessage("Streaming upload failed");

            assertThat(client.abortCount()).isEqualTo(1);
            assertThat(client.completeRequest()).isNull();
            assertThat(memoryContext.getBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testCompleteMultipartPreconditionFailedTranslatesToFileAlreadyExists()
            throws Exception
    {
        FakeS3Client client = new FakeS3Client();
        client.setOnCompleteMultipartUpload(_ -> {
            throw S3Exception.builder().statusCode(HTTP_PRECON_FAILED).message("Precondition Failed").build();
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty());
            out.write(sequentialBytes(PART_SIZE + 16));

            assertThatThrownBy(out::close)
                    .isInstanceOf(FileAlreadyExistsException.class);

            assertThat(client.abortCount()).isEqualTo(1);
            assertThat(memoryContext.getBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testAbortAwaitsInFlightUploadAndAbortsMultipartOnce()
            throws Exception
    {
        CountDownLatch part1Started = new CountDownLatch(1);
        CountDownLatch releasePart1 = new CountDownLatch(1);

        FakeS3Client client = new FakeS3Client();
        client.setOnUploadPart(request -> {
            if (request.partNumber() == 1) {
                part1Started.countDown();
                awaitLatch(releasePart1);
            }
            return defaultUploadPartResponse(request);
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.empty());
            out.write(sequentialBytes(PART_SIZE));
            out.flush();
            assertThat(part1Started.await(5, SECONDS)).isTrue();

            Future<?> abortFuture = executor.submit(() -> {
                out.abort();
                return null;
            });

            // Abort waits for active uploadPart to finish before calling abortMultipartUpload
            Thread.sleep(100);
            assertThat(client.abortCount()).isZero();

            releasePart1.countDown();
            abortFuture.get(5, SECONDS);

            assertThat(client.abortCount()).isEqualTo(1);
            assertThat(memoryContext.getBytes()).isZero();
            // Subsequent close() is a no-op
            out.close();
            assertThat(client.abortCount()).isEqualTo(1);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(S3ChecksumAlgorithm.class)
    void testChecksumsSseAndRequestAttributesPreserved(S3ChecksumAlgorithm checksumAlgorithm)
            throws Exception
    {
        FakeS3Client client = new FakeS3Client();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            S3Context kmsContext = new S3Context(
                    PART_SIZE,
                    3,
                    true,
                    S3SseContext.of(S3SseType.KMS, "kms-key-123", null),
                    Optional.empty(),
                    StorageClassType.STANDARD_IA,
                    ObjectCannedAcl.BUCKET_OWNER_FULL_CONTROL,
                    checksumAlgorithm);

            byte[] data = sequentialBytes(PART_SIZE * 2 + 128);
            try (S3OutputStream out = new S3OutputStream(memoryContext, executor, client, kmsContext, LOCATION, Optional.empty())) {
                out.write(data);
            }

            ChecksumAlgorithm expectedChecksum = toChecksumAlgorithm(checksumAlgorithm);
            CreateMultipartUploadRequest createRequest = client.createRequest();
            assertThat(createRequest.storageClass()).isEqualTo(StorageClass.STANDARD_IA);
            assertThat(createRequest.acl()).isEqualTo(ObjectCannedACL.BUCKET_OWNER_FULL_CONTROL);
            assertThat(createRequest.requestPayer()).isEqualTo(RequestPayer.REQUESTER);
            assertThat(createRequest.checksumAlgorithm()).isEqualTo(expectedChecksum);
            assertThat(createRequest.serverSideEncryption()).isEqualTo(ServerSideEncryption.AWS_KMS);
            assertThat(createRequest.ssekmsKeyId()).isEqualTo("kms-key-123");

            assertThat(client.uploadPartRequests()).hasSize(3);
            for (UploadPartRequest uploadRequest : client.uploadPartRequests()) {
                assertThat(uploadRequest.requestPayer()).isEqualTo(RequestPayer.REQUESTER);
                assertThat(uploadRequest.checksumAlgorithm()).isEqualTo(expectedChecksum);
            }

            CompleteMultipartUploadRequest completeRequest = client.completeRequest();
            assertThat(completeRequest.requestPayer()).isEqualTo(RequestPayer.REQUESTER);
            List<CompletedPart> completedParts = completeRequest.multipartUpload().parts();
            assertThat(completedParts).extracting(CompletedPart::partNumber).containsExactly(1, 2, 3);
            for (CompletedPart part : completedParts) {
                switch (checksumAlgorithm) {
                    case DEFAULT -> {
                        assertThat(part.checksumCRC32()).isNull();
                        assertThat(part.checksumCRC32C()).isNull();
                        assertThat(part.checksumSHA1()).isNull();
                        assertThat(part.checksumSHA256()).isNull();
                    }
                    case CRC32 -> assertThat(part.checksumCRC32()).isEqualTo("crc32-" + part.partNumber());
                    case CRC32C -> assertThat(part.checksumCRC32C()).isEqualTo("crc32c-" + part.partNumber());
                    case SHA1 -> assertThat(part.checksumSHA1()).isEqualTo("sha1-" + part.partNumber());
                    case SHA256 -> assertThat(part.checksumSHA256()).isEqualTo("sha256-" + part.partNumber());
                }
            }
            assertThat(client.assembledMultipartData()).isEqualTo(data);
            assertThat(memoryContext.getBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testSseCustomerKeyPreservedOnMultipartUploads()
            throws Exception
    {
        EncryptionKey key = randomAes256();
        FakeS3Client client = new FakeS3Client();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));
        try {
            byte[] data = sequentialBytes(PART_SIZE + 64);
            try (S3OutputStream out = new S3OutputStream(memoryContext, executor, client, defaultContext(2), LOCATION, Optional.of(key))) {
                out.write(data);
            }

            assertThat(client.createRequest().sseCustomerKey()).isEqualTo(encoded(key));
            assertThat(client.createRequest().sseCustomerKeyMD5()).isEqualTo(md5Checksum(key));
            assertThat(client.createRequest().sseCustomerAlgorithm()).isEqualTo(key.algorithm());

            assertThat(client.uploadPartRequests()).hasSize(2);
            for (UploadPartRequest uploadRequest : client.uploadPartRequests()) {
                assertThat(uploadRequest.sseCustomerKey()).isEqualTo(encoded(key));
                assertThat(uploadRequest.sseCustomerKeyMD5()).isEqualTo(md5Checksum(key));
                assertThat(uploadRequest.sseCustomerAlgorithm()).isEqualTo(key.algorithm());
            }

            assertThat(client.completeRequest().sseCustomerKey()).isEqualTo(encoded(key));
            assertThat(client.completeRequest().sseCustomerKeyMD5()).isEqualTo(md5Checksum(key));
            assertThat(client.completeRequest().sseCustomerAlgorithm()).isEqualTo(key.algorithm());
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static S3Context defaultContext(int maxConcurrentUploads)
    {
        return new S3Context(
                PART_SIZE,
                maxConcurrentUploads,
                false,
                S3SseContext.of(S3SseType.NONE, null, null),
                Optional.empty(),
                StorageClassType.STANDARD,
                ObjectCannedAcl.NONE,
                S3ChecksumAlgorithm.DEFAULT);
    }

    private static UploadPartResponse defaultUploadPartResponse(UploadPartRequest request)
    {
        UploadPartResponse.Builder builder = UploadPartResponse.builder()
                .eTag("etag-" + request.partNumber());
        if (request.checksumAlgorithm() != null) {
            switch (request.checksumAlgorithm()) {
                case CRC32 -> builder.checksumCRC32("crc32-" + request.partNumber());
                case CRC32_C -> builder.checksumCRC32C("crc32c-" + request.partNumber());
                case SHA1 -> builder.checksumSHA1("sha1-" + request.partNumber());
                case SHA256 -> builder.checksumSHA256("sha256-" + request.partNumber());
                default -> {}
            }
        }
        return builder.build();
    }

    private static byte[] sequentialBytes(int length)
    {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) ((i * 31) & 0xFF);
        }
        return data;
    }

    private static void awaitLatch(CountDownLatch latch)
    {
        try {
            assertThat(latch.await(5, SECONDS)).isTrue();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private static final class FakeS3Client
            implements S3Client
    {
        private final AtomicInteger putObjectCount = new AtomicInteger();
        private final AtomicReference<byte[]> putObjectData = new AtomicReference<>();
        private final AtomicInteger createMultipartCount = new AtomicInteger();
        private final AtomicReference<CreateMultipartUploadRequest> createRequest = new AtomicReference<>();
        private final List<UploadPartRequest> uploadPartRequests = new CopyOnWriteArrayList<>();
        private final Map<Integer, byte[]> uploadedParts = new ConcurrentHashMap<>();
        private final AtomicReference<CompleteMultipartUploadRequest> completeRequest = new AtomicReference<>();
        private final AtomicInteger abortCount = new AtomicInteger();
        private final AtomicInteger currentConcurrentUploads = new AtomicInteger();
        private final AtomicInteger maxConcurrentUploads = new AtomicInteger();

        private volatile Function<CreateMultipartUploadRequest, CreateMultipartUploadResponse> onCreateMultipartUpload =
                _ -> CreateMultipartUploadResponse.builder().uploadId("upload-1").build();
        private volatile Function<UploadPartRequest, UploadPartResponse> onUploadPart = TestS3OutputStream::defaultUploadPartResponse;
        private volatile Function<CompleteMultipartUploadRequest, CompleteMultipartUploadResponse> onCompleteMultipartUpload =
                _ -> CompleteMultipartUploadResponse.builder().eTag("final-etag").build();

        public void setOnCreateMultipartUpload(Function<CreateMultipartUploadRequest, CreateMultipartUploadResponse> onCreateMultipartUpload)
        {
            this.onCreateMultipartUpload = onCreateMultipartUpload;
        }

        public void setOnUploadPart(Function<UploadPartRequest, UploadPartResponse> onUploadPart)
        {
            this.onUploadPart = onUploadPart;
        }

        public void setOnCompleteMultipartUpload(Function<CompleteMultipartUploadRequest, CompleteMultipartUploadResponse> onCompleteMultipartUpload)
        {
            this.onCompleteMultipartUpload = onCompleteMultipartUpload;
        }

        public int putObjectCount()
        {
            return putObjectCount.get();
        }

        public byte[] putObjectData()
        {
            return putObjectData.get();
        }

        public int createMultipartCount()
        {
            return createMultipartCount.get();
        }

        public CreateMultipartUploadRequest createRequest()
        {
            return createRequest.get();
        }

        public List<UploadPartRequest> uploadPartRequests()
        {
            return uploadPartRequests;
        }

        public CompleteMultipartUploadRequest completeRequest()
        {
            return completeRequest.get();
        }

        public int abortCount()
        {
            return abortCount.get();
        }

        public int maxConcurrentUploadParts()
        {
            return maxConcurrentUploads.get();
        }

        public byte[] assembledMultipartData()
        {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            for (CompletedPart part : completeRequest.get().multipartUpload().parts()) {
                byte[] bytes = uploadedParts.get(part.partNumber());
                out.writeBytes(bytes);
            }
            return out.toByteArray();
        }

        @Override
        public PutObjectResponse putObject(PutObjectRequest request, RequestBody requestBody)
        {
            putObjectCount.incrementAndGet();
            putObjectData.set(readBody(requestBody));
            return PutObjectResponse.builder().eTag("put-etag").build();
        }

        @Override
        public CreateMultipartUploadResponse createMultipartUpload(CreateMultipartUploadRequest request)
        {
            createMultipartCount.incrementAndGet();
            createRequest.set(request);
            return onCreateMultipartUpload.apply(request);
        }

        @Override
        public UploadPartResponse uploadPart(UploadPartRequest request, RequestBody requestBody)
        {
            int active = currentConcurrentUploads.incrementAndGet();
            maxConcurrentUploads.accumulateAndGet(active, Math::max);
            try {
                uploadPartRequests.add(request);
                uploadedParts.put(request.partNumber(), readBody(requestBody));
                return onUploadPart.apply(request);
            }
            finally {
                currentConcurrentUploads.decrementAndGet();
            }
        }

        @Override
        public CompleteMultipartUploadResponse completeMultipartUpload(CompleteMultipartUploadRequest request)
        {
            completeRequest.set(request);
            return onCompleteMultipartUpload.apply(request);
        }

        @Override
        public AbortMultipartUploadResponse abortMultipartUpload(AbortMultipartUploadRequest request)
        {
            abortCount.incrementAndGet();
            return AbortMultipartUploadResponse.builder().build();
        }

        @Override
        public String serviceName()
        {
            return SERVICE_NAME;
        }

        @Override
        public void close() {}

        private static byte[] readBody(RequestBody requestBody)
        {
            try (InputStream stream = requestBody.contentStreamProvider().newStream()) {
                return stream.readAllBytes();
            }
            catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
