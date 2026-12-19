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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.concurrent.BoundedExecutor;
import io.airlift.json.JsonCodec;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.RollbackAction;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.spi.NodeVersion;
import io.trino.spi.Page;
import io.trino.spi.PageIndexer;
import io.trino.spi.PageIndexerFactory;
import io.trino.spi.PageSorter;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.BYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_WRITER_CLOSE_ERROR;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestIcebergPageSink
{
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "part", Types.LongType.get()),
            Types.NestedField.optional(2, "val", Types.LongType.get()));
    private static final PartitionSpec PARTITIONED_SPEC = PartitionSpec.builderFor(SCHEMA)
            .identity("part")
            .build();
    private static final List<IcebergColumnHandle> PARTITION_COLUMNS = ImmutableList.of(
            new IcebergColumnHandle(
                    ColumnIdentity.primitiveColumnIdentity(1, "part"),
                    BIGINT,
                    ImmutableList.of(),
                    BIGINT,
                    false,
                    Optional.empty()),
            new IcebergColumnHandle(
                    ColumnIdentity.primitiveColumnIdentity(2, "val"),
                    BIGINT,
                    ImmutableList.of(),
                    BIGINT,
                    false,
                    Optional.empty()));
    private static final JsonCodec<CommitTaskData> COMMIT_TASK_CODEC = JsonCodec.jsonCodec(CommitTaskData.class);

    @Test
    void testParallelAsyncFinish()
            throws Exception
    {
        CountDownLatch allFourCommitting = new CountDownLatch(4);
        CountDownLatch releaseCommits = new CountDownLatch(1);
        FakeFileWriterFactory writerFactory = new FakeFileWriterFactory(index -> new FakeIcebergFileWriter(
                "writer-" + index,
                1000,
                500,
                250,
                77,
                () -> {
                    allFourCommitting.countDown();
                    awaitLatch(releaseCommits);
                }));

        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-iceberg-sink-%s"));
        try {
            IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, writerFactory, DataSize.of(100, MEGABYTE), Optional.of(executor));
            assertThat(sink.appendPage(createPage(new long[] {1, 2, 3, 4}, new long[] {10, 20, 30, 40})).isDone()).isTrue();
            assertThat(sink.getMemoryUsage()).isEqualTo(4 * 500L);
            assertThat(sink.getCompletedBytes()).isEqualTo(4 * 1000L);

            CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
            assertThat(finishFuture.isDone()).isFalse();

            // All 4 writers must enter commit() concurrently
            assertThat(allFourCommitting.await(5, SECONDS)).isTrue();

            releaseCommits.countDown();
            Collection<Slice> tasks = finishFuture.get(5, SECONDS);

            assertThat(tasks).hasSize(4);
            assertThat(sink.getCompletedBytes()).isEqualTo(4 * (1000L + 250L));
            assertThat(sink.getValidationCpuNanos()).isEqualTo(4 * 77L);
            assertThat(sink.getMemoryUsage()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testPartialFailureDuringFinishRollsBackCommittedFailedAndPendingWriters()
            throws Exception
    {
        CountDownLatch firstTwoStarted = new CountDownLatch(2);
        CountDownLatch releaseWriter0 = new CountDownLatch(1);
        CountDownLatch releaseWriter1Failure = new CountDownLatch(1);

        FakeFileWriterFactory writerFactory = new FakeFileWriterFactory(index -> new FakeIcebergFileWriter(
                "writer-" + index,
                1000,
                500,
                100,
                0,
                () -> {
                    if (index == 0) {
                        firstTwoStarted.countDown();
                        awaitLatch(releaseWriter0);
                    }
                    else if (index == 1) {
                        firstTwoStarted.countDown();
                        awaitLatch(releaseWriter1Failure);
                        throw new TrinoException(ICEBERG_WRITER_CLOSE_ERROR, "Simulated commit failure on writer 1");
                    }
                }));

        ExecutorService rawExecutor = newCachedThreadPool(daemonThreadsNamed("test-iceberg-sink-%s"));
        BoundedExecutor boundedExecutor = new BoundedExecutor(rawExecutor, 2);
        try {
            IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, writerFactory, DataSize.of(100, MEGABYTE), Optional.of(boundedExecutor));
            sink.appendPage(createPage(new long[] {1, 2, 3, 4}, new long[] {10, 20, 30, 40}));

            CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
            assertThat(firstTwoStarted.await(5, SECONDS)).isTrue();

            // Writer 1 fails first (setting aborted=true so queued writers 2 and 3 skip commit),
            // while writer 0 finishes committing.
            releaseWriter1Failure.countDown();
            Thread.sleep(100);
            releaseWriter0.countDown();

            assertThatThrownBy(() -> getFutureValue(finishFuture))
                    .isInstanceOf(TrinoException.class)
                    .hasMessage("Simulated commit failure on writer 1");

            sink.abort();

            List<FakeIcebergFileWriter> writers = writerFactory.createdWriters();
            assertThat(writers).hasSize(4);
            // Writer 0 committed then rolled back via committed RollbackAction
            assertThat(writers.get(0).commitCalled()).isTrue();
            assertThat(writers.get(0).committedRollbackCount()).isEqualTo(1);
            assertThat(writers.get(0).writerRollbackCount()).isZero();
            // Writer 1 failed in commit and rolled back via writer.rollback()
            assertThat(writers.get(1).commitCalled()).isTrue();
            assertThat(writers.get(1).writerRollbackCount()).isEqualTo(1);
            // Writers 2 & 3 were queued when writer 1 failed, so they skipped commit and rolled back via writer.rollback()
            assertThat(writers.get(2).commitCalled()).isFalse();
            assertThat(writers.get(2).writerRollbackCount()).isEqualTo(1);
            assertThat(writers.get(3).commitCalled()).isFalse();
            assertThat(writers.get(3).writerRollbackCount()).isEqualTo(1);
        }
        finally {
            rawExecutor.shutdownNow();
        }
    }

    @Test
    void testAbortWhileFinishInProgressAwaitsCommittingAndSkipsPending()
            throws Exception
    {
        CountDownLatch firstTwoStarted = new CountDownLatch(2);
        CountDownLatch releaseCommitting = new CountDownLatch(1);

        FakeFileWriterFactory writerFactory = new FakeFileWriterFactory(index -> new FakeIcebergFileWriter(
                "writer-" + index,
                1000,
                500,
                100,
                0,
                () -> {
                    firstTwoStarted.countDown();
                    awaitLatch(releaseCommitting);
                }));

        ExecutorService rawExecutor = newCachedThreadPool(daemonThreadsNamed("test-iceberg-sink-%s"));
        BoundedExecutor boundedExecutor = new BoundedExecutor(rawExecutor, 2);
        try {
            IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, writerFactory, DataSize.of(100, MEGABYTE), Optional.of(boundedExecutor));
            sink.appendPage(createPage(new long[] {1, 2, 3, 4}, new long[] {10, 20, 30, 40}));

            CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
            assertThat(firstTwoStarted.await(5, SECONDS)).isTrue();

            Future<?> abortFuture = rawExecutor.submit(sink::abort);

            // abort() must wait for the 2 actively committing writers to finish before returning
            Thread.sleep(100);
            assertThat(abortFuture.isDone()).isFalse();

            releaseCommitting.countDown();
            abortFuture.get(5, SECONDS);

            List<FakeIcebergFileWriter> writers = writerFactory.createdWriters();
            assertThat(writers).hasSize(4);
            // First 2 committed while abort waited, then their committed rollback actions ran
            assertThat(writers.get(0).commitCalled()).isTrue();
            assertThat(writers.get(0).committedRollbackCount()).isEqualTo(1);
            assertThat(writers.get(1).commitCalled()).isTrue();
            assertThat(writers.get(1).committedRollbackCount()).isEqualTo(1);
            // Queued writers 2 & 3 were claimed by abort() before running and never committed
            assertThat(writers.get(2).commitCalled()).isFalse();
            assertThat(writers.get(2).writerRollbackCount()).isEqualTo(1);
            assertThat(writers.get(3).commitCalled()).isFalse();
            assertThat(writers.get(3).writerRollbackCount()).isEqualTo(1);

            assertThatThrownBy(() -> getFutureValue(finishFuture))
                    .isInstanceOf(RuntimeException.class);
        }
        finally {
            rawExecutor.shutdownNow();
        }
    }

    @Test
    void testAsyncRolloverOverlapAndBackpressure()
            throws Exception
    {
        CountDownLatch writer0Committing = new CountDownLatch(1);
        CountDownLatch releaseWriter0 = new CountDownLatch(1);
        CountDownLatch writer1Committing = new CountDownLatch(1);
        CountDownLatch releaseWriter1 = new CountDownLatch(1);

        FakeFileWriterFactory writerFactory = new FakeFileWriterFactory(index -> new FakeIcebergFileWriter(
                "writer-" + index,
                200,
                500,
                50,
                10,
                () -> {
                    if (index == 0) {
                        writer0Committing.countDown();
                        awaitLatch(releaseWriter0);
                    }
                    else if (index == 1) {
                        writer1Committing.countDown();
                        awaitLatch(releaseWriter1);
                    }
                }));

        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-iceberg-sink-%s"));
        try {
            IcebergPageSink sink = createPageSink(PartitionSpec.unpartitioned(), writerFactory, DataSize.of(100, BYTE), Optional.of(executor));

            // Page 1 opens writer 0 (200 bytes > 100B target)
            assertThat(sink.appendPage(createPage(new long[] {1}, new long[] {10})).isDone()).isTrue();

            // Page 2 triggers async rollover of writer 0 and opens writer 1 without blocking the driver
            CompletableFuture<?> afterFirstRollover = sink.appendPage(createPage(new long[] {1}, new long[] {20}));
            assertThat(afterFirstRollover.isDone()).isTrue();
            assertThat(writer0Committing.await(5, SECONDS)).isTrue();
            assertThat(sink.getMemoryUsage()).isEqualTo(1000L);

            // Page 3 triggers rollover of writer 1 while writer 0 is still closing -> returns incomplete backpressure future
            CompletableFuture<?> afterSecondRollover = sink.appendPage(createPage(new long[] {1}, new long[] {30}));
            assertThat(afterSecondRollover.isDone()).isFalse();
            assertThat(writer1Committing.await(5, SECONDS)).isTrue();

            releaseWriter0.countDown();
            afterSecondRollover.get(5, SECONDS);

            CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
            assertThat(finishFuture.isDone()).isFalse();
            releaseWriter1.countDown();

            Collection<Slice> tasks = finishFuture.get(5, SECONDS);
            assertThat(tasks).hasSize(3);
            assertThat(sink.getCompletedBytes()).isEqualTo(3 * (200L + 50L));
            assertThat(sink.getValidationCpuNanos()).isEqualTo(30L);
            assertThat(sink.getMemoryUsage()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testRolloverFailurePropagatesAndRollsBackOpenWriters()
            throws Exception
    {
        CountDownLatch allowWriter0Failure = new CountDownLatch(1);
        CountDownLatch writer0Failed = new CountDownLatch(1);
        FakeFileWriterFactory writerFactory = new FakeFileWriterFactory(index -> new FakeIcebergFileWriter(
                "writer-" + index,
                200,
                500,
                50,
                0,
                () -> {
                    if (index == 0) {
                        awaitLatch(allowWriter0Failure);
                        try {
                            throw new TrinoException(ICEBERG_WRITER_CLOSE_ERROR, "Rollover commit failed");
                        }
                        finally {
                            writer0Failed.countDown();
                        }
                    }
                }));

        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-iceberg-sink-%s"));
        try {
            IcebergPageSink sink = createPageSink(PartitionSpec.unpartitioned(), writerFactory, DataSize.of(100, BYTE), Optional.of(executor));
            sink.appendPage(createPage(new long[] {1}, new long[] {10}));
            sink.appendPage(createPage(new long[] {1}, new long[] {20}));
            allowWriter0Failure.countDown();
            assertThat(writer0Failed.await(5, SECONDS)).isTrue();

            CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
            assertThatThrownBy(() -> getFutureValue(finishFuture))
                    .isInstanceOf(TrinoException.class)
                    .hasMessage("Rollover commit failed");

            sink.abort();
            List<FakeIcebergFileWriter> writers = writerFactory.createdWriters();
            assertThat(writers).hasSize(2);
            assertThat(writers.get(0).writerRollbackCount()).isEqualTo(1);
            assertThat(writers.get(1).commitCalled()).isFalse();
            assertThat(writers.get(1).writerRollbackCount()).isEqualTo(1);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testParallelCloseIdleWriters()
            throws Exception
    {
        CountDownLatch allThreeCommitting = new CountDownLatch(3);
        CountDownLatch releaseCommits = new CountDownLatch(1);
        long largeWriteBytes = DataSize.of(32, MEGABYTE).toBytes();
        FakeFileWriterFactory writerFactory = new FakeFileWriterFactory(index -> new FakeIcebergFileWriter(
                "writer-" + index,
                largeWriteBytes,
                1000,
                100,
                0,
                () -> {
                    allThreeCommitting.countDown();
                    awaitLatch(releaseCommits);
                }));

        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-iceberg-sink-%s"));
        try {
            IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, writerFactory, DataSize.of(100, MEGABYTE), Optional.of(executor));
            sink.appendPage(createPage(new long[] {1, 2, 3}, new long[] {10, 20, 30}));

            // First call marks writers as inactive
            sink.closeIdleWriters();
            assertThat(sink.getMemoryUsage()).isEqualTo(3000L);

            // Second call closes all 3 idle writers concurrently
            Future<?> closeIdleFuture = executor.submit(sink::closeIdleWriters);
            assertThat(allThreeCommitting.await(5, SECONDS)).isTrue();
            assertThat(closeIdleFuture.isDone()).isFalse();

            releaseCommits.countDown();
            closeIdleFuture.get(5, SECONDS);

            assertThat(sink.getMemoryUsage()).isZero();
            assertThat(sink.finish().get(5, SECONDS)).hasSize(3);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testSynchronousCloseMode()
    {
        FakeFileWriterFactory writerFactory = new FakeFileWriterFactory(index -> new FakeIcebergFileWriter(
                "writer-" + index,
                500,
                250,
                50,
                12,
                () -> {}));

        IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, writerFactory, DataSize.of(100, MEGABYTE), Optional.empty());
        sink.appendPage(createPage(new long[] {1, 2}, new long[] {10, 20}));

        CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
        assertThat(finishFuture.isDone()).isTrue();
        assertThat(getFutureValue(finishFuture)).hasSize(2);
        assertThat(sink.getCompletedBytes()).isEqualTo(1100L);
        assertThat(sink.getValidationCpuNanos()).isEqualTo(24L);
        assertThat(sink.getMemoryUsage()).isZero();
    }

    private static IcebergPageSink createPageSink(
            PartitionSpec partitionSpec,
            IcebergFileWriterFactory writerFactory,
            DataSize targetMaxFileSize,
            Optional<Executor> writerCloseExecutor)
    {
        return new IcebergPageSink(
                SCHEMA,
                partitionSpec,
                LocationProviders.locationsFor("memory:///table", ImmutableMap.of()),
                new DefaultIcebergFileNameProvider(),
                writerFactory,
                new SimplePageIndexerFactory(),
                new MemoryFileSystemFactory().create(SESSION),
                PARTITION_COLUMNS,
                COMMIT_TASK_CODEC,
                SESSION,
                PARQUET,
                ImmutableMap.of(),
                100,
                ImmutableList.of(),
                0,
                targetMaxFileSize,
                DataSize.of(16, MEGABYTE),
                10,
                Optional.empty(),
                TESTING_TYPE_MANAGER,
                new UnsupportedPageSorter(),
                writerCloseExecutor);
    }

    private static Page createPage(long[] parts, long[] values)
    {
        BlockBuilder partBuilder = BIGINT.createFixedSizeBlockBuilder(parts.length);
        BlockBuilder valueBuilder = BIGINT.createFixedSizeBlockBuilder(values.length);
        for (int i = 0; i < parts.length; i++) {
            BIGINT.writeLong(partBuilder, parts[i]);
            BIGINT.writeLong(valueBuilder, values[i]);
        }
        return new Page(partBuilder.build(), valueBuilder.build());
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

    private static final class FakeFileWriterFactory
            extends IcebergFileWriterFactory
    {
        private final Function<Integer, FakeIcebergFileWriter> supplier;
        private final AtomicInteger nextIndex = new AtomicInteger();
        private final List<FakeIcebergFileWriter> createdWriters = new CopyOnWriteArrayList<>();

        private FakeFileWriterFactory(Function<Integer, FakeIcebergFileWriter> supplier)
        {
            super(TESTING_TYPE_MANAGER,
                    new NodeVersion("test"),
                    new FileFormatDataSourceStats(),
                    new IcebergConfig(),
                    new OrcReaderConfig(),
                    new OrcWriterConfig(),
                    new ParquetWriterConfig());
            this.supplier = supplier;
        }

        public List<FakeIcebergFileWriter> createdWriters()
        {
            return createdWriters;
        }

        @Override
        public IcebergFileWriter createDataFileWriter(
                TrinoFileSystem fileSystem,
                Location outputPath,
                Schema icebergSchema,
                ConnectorSession session,
                IcebergFileFormat fileFormat,
                MetricsConfig metricsConfig,
                Map<String, String> storageProperties)
        {
            FakeIcebergFileWriter writer = supplier.apply(nextIndex.getAndIncrement());
            createdWriters.add(writer);
            return writer;
        }
    }

    private static final class FakeIcebergFileWriter
            implements IcebergFileWriter
    {
        private final String name;
        private final long bytesPerAppend;
        private final long commitFooterBytes;
        private final long validationNanosOnCommit;
        private final Runnable onCommit;
        private final AtomicLong writtenBytes = new AtomicLong();
        private final AtomicLong memoryUsage;
        private final AtomicLong validationCpuNanos = new AtomicLong();
        private final AtomicBoolean commitCalled = new AtomicBoolean();
        private final AtomicInteger committedRollbackCount = new AtomicInteger();
        private final AtomicInteger writerRollbackCount = new AtomicInteger();

        private FakeIcebergFileWriter(
                String name,
                long bytesPerAppend,
                long initialMemory,
                long commitFooterBytes,
                long validationNanosOnCommit,
                Runnable onCommit)
        {
            this.name = name;
            this.bytesPerAppend = bytesPerAppend;
            this.commitFooterBytes = commitFooterBytes;
            this.validationNanosOnCommit = validationNanosOnCommit;
            this.onCommit = onCommit;
            this.memoryUsage = new AtomicLong(initialMemory);
        }

        public boolean commitCalled()
        {
            return commitCalled.get();
        }

        public int committedRollbackCount()
        {
            return committedRollbackCount.get();
        }

        public int writerRollbackCount()
        {
            return writerRollbackCount.get();
        }

        @Override
        public FileMetrics getFileMetrics()
        {
            return new FileMetrics(new Metrics(1L, null, null, null, null, null, null), Optional.empty());
        }

        @Override
        public long getWrittenBytes()
        {
            return writtenBytes.get();
        }

        @Override
        public long getMemoryUsage()
        {
            return memoryUsage.get();
        }

        @Override
        public void appendRows(Page dataPage)
        {
            writtenBytes.addAndGet(bytesPerAppend);
        }

        @Override
        public RollbackAction commit()
        {
            commitCalled.set(true);
            onCommit.run();
            writtenBytes.addAndGet(commitFooterBytes);
            validationCpuNanos.addAndGet(validationNanosOnCommit);
            memoryUsage.set(0);
            return committedRollbackCount::incrementAndGet;
        }

        @Override
        public void rollback()
        {
            writerRollbackCount.incrementAndGet();
            memoryUsage.set(0);
        }

        @Override
        public long getValidationCpuNanos()
        {
            return validationCpuNanos.get();
        }

        @Override
        public String toString()
        {
            return name;
        }
    }

    private static final class SimplePageIndexerFactory
            implements PageIndexerFactory
    {
        @Override
        public PageIndexer createPageIndexer(List<Type> types)
        {
            return new PageIndexer()
            {
                private final Map<Long, Integer> partitionIds = new HashMap<>();

                @Override
                public int[] indexPage(Page page)
                {
                    int[] indexes = new int[page.getPositionCount()];
                    if (types.isEmpty()) {
                        partitionIds.putIfAbsent(0L, 0);
                        return indexes;
                    }
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        long key = BIGINT.getLong(page.getBlock(0), position);
                        indexes[position] = partitionIds.computeIfAbsent(key, _ -> partitionIds.size());
                    }
                    return indexes;
                }

                @Override
                public int getMaxIndex()
                {
                    return partitionIds.size() - 1;
                }
            };
        }
    }

    private static final class UnsupportedPageSorter
            implements PageSorter
    {
        @Override
        public Iterator<Page> sort(List<Type> types, List<Page> pages, List<Integer> sortChannels, List<SortOrder> sortOrders, int expectedPositions)
        {
            throw new UnsupportedOperationException();
        }
    }
}
