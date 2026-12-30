/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.metadata.TestingClientSchemaGetter;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.metrics.TestingScannerMetricGroup;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.PbServerNode;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.tablet.TestTabletServerGateway;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE1;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE2;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.record.TestData.TEST_SCHEMA_GETTER;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getFetchLogData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeFetchLogResponse;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithBaseOffset;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests delivery and timeout handling in a log scanner poll. */
class AbstractLogScannerPollTest {

    @Test
    void testAuthorizationFailurePreservesUndeliveredOffsets() throws Exception {
        TableBucket frozen = new TableBucket(DATA1_TABLE_ID, 0);
        TableBucket denied = new TableBucket(DATA1_TABLE_ID, 1);
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(frozen, 0L));
        status.assignScanBuckets(Collections.singletonMap(denied, 0L));
        Configuration conf = new Configuration();
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetchBuffer buffer = new LogFetchBuffer();
        LogFetcher fetcher = bufferedFetcher(status, conf, updater, metrics, buffer);

        try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
                TestScanner scanner = new TestScanner(status, fetcher, metrics, conf, updater)) {
            buffer.add(recordsFetch(frozen, context, status, true));
            buffer.add(
                    new DefaultCompletedFetch(
                            denied,
                            DATA1_TABLE_PATH,
                            FetchLogResultForBucket.error(
                                    denied, new ApiError(Errors.AUTHORIZATION_EXCEPTION, "denied")),
                            context,
                            status,
                            status.assignmentVersion(),
                            true,
                            0L,
                            null));

            assertThatThrownBy(() -> scanner.poll(Duration.ZERO))
                    .isInstanceOf(AuthorizationException.class);
            assertThat(status.allConsumed().get(frozen).getOffset()).isZero();
            assertThat(status.allConsumed().get(denied).getOffset()).isZero();
            status.unassignScanBuckets(Collections.singletonList(denied));
            assertThat(status.fetchableBuckets(ignored -> true)).containsExactly(frozen);
            buffer.retainAll(Collections.singleton(frozen));
            buffer.add(recordsFetch(frozen, context, status, true));
            ScanRecords retry = scanner.poll(Duration.ZERO);
            assertThat(retry.records(frozen)).hasSize(DATA1.size());
            assertThat(retry.finishedBuckets()).containsExactly(frozen);
            assertThat(status.allConsumed().get(frozen).getOffset()).isEqualTo(DATA1.size());
            assertThat(scanner.poll(Duration.ZERO).finishedBuckets()).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testResultConversionFailureReplaysUndeliveredFetch(boolean partial) throws Exception {
        int maxRecords = partial ? DATA1.size() / 2 + 1 : DATA1.size() + 1;
        TableBucket frozen = new TableBucket(DATA1_TABLE_ID, 0);
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(frozen, 0L));
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, maxRecords);
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetchBuffer buffer = new LogFetchBuffer();
        LogFetcher fetcher = bufferedFetcher(status, conf, updater, metrics, buffer);

        try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
                TestScanner scanner = new TestScanner(status, fetcher, metrics, conf, updater)) {
            buffer.add(recordsFetch(frozen, context, status, true));
            scanner.resultFailure = new IllegalStateException("result conversion failed");
            assertThatThrownBy(() -> scanner.poll(Duration.ZERO)).isSameAs(scanner.resultFailure);
            assertThat(status.allConsumed().get(frozen).getOffset()).isZero();

            scanner.resultFailure = null;
            buffer.add(recordsFetch(frozen, context, status, true));
            ScanRecords retry = scanner.poll(Duration.ZERO);
            assertThat(retry.records(frozen).get(0).logOffset()).isZero();
            if (partial) {
                assertThat(retry.finishedBuckets()).isEmpty();
                assertThat(status.allConsumed().get(frozen).getOffset()).isEqualTo(maxRecords);
                retry = scanner.poll(Duration.ZERO);
                assertThat(retry.records(frozen).get(0).logOffset()).isEqualTo(maxRecords);
            }
            assertThat(retry.finishedBuckets()).containsExactly(frozen);
            assertThat(status.allConsumed().get(frozen).getOffset()).isEqualTo(DATA1.size());
        }
    }

    @Test
    void testTypedScannerPojoConversionFailureReplaysUndeliveredFetch() throws Exception {
        TableBucket frozen = new TableBucket(DATA1_TABLE_ID, 0);
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(frozen, 0L));
        Configuration conf = new Configuration();
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetchBuffer buffer = new LogFetchBuffer();
        LogFetcher fetcher = bufferedFetcher(status, conf, updater, metrics, buffer);

        ThrowingPojo.FAIL_ONCE.set(true);
        try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
                TestLogScanner delegate =
                        new TestLogScanner(status, fetcher, metrics, conf, updater);
                TypedLogScanner<ThrowingPojo> typedScanner =
                        new TypedLogScannerImpl<>(
                                delegate, ThrowingPojo.class, DATA1_TABLE_INFO, null)) {
            buffer.add(recordsFetch(frozen, context, status, true));
            assertThatThrownBy(() -> typedScanner.poll(Duration.ZERO))
                    .hasRootCauseInstanceOf(IllegalStateException.class)
                    .hasRootCauseMessage("pojo failure");
            assertThat(status.allConsumed().get(frozen).getOffset()).isZero();
            assertThat(status.allBucketsFinished()).isFalse();

            buffer.add(recordsFetch(frozen, context, status, true));
            TypedScanRecords<ThrowingPojo> retry = typedScanner.poll(Duration.ZERO);
            assertThat(retry.records(frozen)).hasSize(DATA1.size());
            assertThat(retry.finishedBuckets()).containsExactly(frozen);
            assertThat(status.allConsumed().get(frozen).getOffset()).isEqualTo(DATA1.size());
            assertThat(status.allBucketsFinished()).isTrue();
        } finally {
            ThrowingPojo.FAIL_ONCE.set(false);
        }
    }

    @Test
    void testPrefetchFailureReplaysUndeliveredFetch() throws Exception {
        TableBucket frozen = new TableBucket(DATA1_TABLE_ID, 0);
        TableBucket active = new TableBucket(DATA1_TABLE_ID, 1);
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(frozen, 0L));
        status.assignScanBuckets(Collections.singletonMap(active, 0L));
        Configuration conf = new Configuration();
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetchBuffer buffer = new LogFetchBuffer();
        TrackingLogFetcher fetcher = bufferedFetcher(status, conf, updater, metrics, buffer);

        try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
                TestScanner scanner = new TestScanner(status, fetcher, metrics, conf, updater)) {
            fetcher.registerTable(
                    new TableScanSpec(DATA1_TABLE_INFO, null, null, Collections.emptyMap()),
                    new TestingClientSchemaGetter(
                            DATA1_TABLE_PATH, new SchemaInfo(DATA1_SCHEMA, 0), updater, conf));
            buffer.add(recordsFetch(frozen, context, status, true));
            buffer.add(recordsFetch(active, context, status, false));
            fetcher.prefetchFailure = new IllegalStateException("prefetch failed");
            assertThatThrownBy(() -> scanner.poll(Duration.ZERO)).isSameAs(fetcher.prefetchFailure);
            assertThat(status.allConsumed().get(frozen).getOffset()).isZero();
            assertThat(status.allConsumed().get(active).getOffset()).isZero();

            fetcher.prefetchFailure = null;
            buffer.add(recordsFetch(frozen, context, status, true));
            buffer.add(recordsFetch(active, context, status, false));
            ScanRecords retry = scanner.poll(Duration.ZERO);
            assertThat(retry.records(frozen)).hasSize(DATA1.size());
            assertThat(retry.records(active)).hasSize(DATA1.size());
            assertThat(retry.finishedBuckets()).containsExactly(frozen);
            assertThat(fetcher.prefetched)
                    .containsExactlyEntriesOf(
                            Collections.singletonMap(active, (long) DATA1.size()));
            assertThat(status.allConsumed().get(frozen).getOffset()).isEqualTo(DATA1.size());
            assertThat(status.allConsumed().get(active).getOffset()).isEqualTo(DATA1.size());
        }
    }

    @Test
    void testPollReturnsPromptlyOnceAllBucketsFinished() throws Exception {
        TableBucket frozen = new TableBucket(DATA1_TABLE_ID, 0);
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(frozen, 0L));
        Configuration conf = new Configuration();
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetchBuffer buffer = new LogFetchBuffer();
        TrackingLogFetcher fetcher = bufferedFetcher(status, conf, updater, metrics, buffer);

        try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
                TestScanner scanner = new TestScanner(status, fetcher, metrics, conf, updater)) {
            buffer.add(
                    new DefaultCompletedFetch(
                            frozen,
                            DATA1_TABLE_PATH,
                            FetchLogResultForBucket.empty(frozen, 0L, -1L).asFrozenAndDrained(0L),
                            context,
                            status,
                            status.assignmentVersion(),
                            true,
                            0L,
                            null));

            ScanRecords finished = scanner.poll(Duration.ofSeconds(10));
            assertThat(finished.isEmpty()).isTrue();
            assertThat(finished.finishedBuckets()).containsExactly(frozen);
            assertThat(fetcher.awaitCalls).isZero();

            ScanRecords subsequent = scanner.poll(Duration.ofSeconds(10));
            assertThat(subsequent.isEmpty()).isTrue();
            assertThat(subsequent.finishedBuckets()).isEmpty();
            assertThat(subsequent.hasProgress()).isFalse();
            assertThat(fetcher.awaitCalls).isZero();
        }
    }

    @Test
    void testCommittedOffsetLookupSharesTimeoutWithFetchWait() throws Exception {
        AtomicLong offsetLookupNanos = new AtomicLong();
        Configuration conf = new Configuration();
        conf.setString(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key(), "group");
        conf.setBoolean(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED.key(), false);

        TestTabletServerGateway gateway =
                new TestTabletServerGateway(false, Collections.emptySet()) {
                    @Override
                    public CompletableFuture<FindConsumerGroupOwnerResponse> findConsumerGroupOwner(
                            FindConsumerGroupOwnerRequest request) {
                        return CompletableFuture.completedFuture(
                                new FindConsumerGroupOwnerResponse()
                                        .setOwner(
                                                new PbServerNode()
                                                        .setNodeId(NODE1.id())
                                                        .setHost(NODE1.host())
                                                        .setPort(NODE1.port())));
                    }

                    @Override
                    public CompletableFuture<GetConsumerOffsetsResponse> getConsumerOffsets(
                            GetConsumerOffsetsRequest request) {
                        offsetLookupNanos.set(System.nanoTime());
                        return CompletableFuture.completedFuture(new GetConsumerOffsetsResponse());
                    }
                };
        TestingMetadataUpdater metadataUpdater =
                new TestingMetadataUpdater(
                        TestingMetadataUpdater.COORDINATOR,
                        Collections.singletonList(NODE1),
                        Collections.emptyMap(),
                        Collections.singletonMap(NODE1.id(), gateway),
                        conf);
        LogScannerStatus status = new LogScannerStatus();
        status.assignFromCommittedOffset(new TableBucket(1L, 0));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        TrackingLogFetcher fetcher = new TrackingLogFetcher(status, conf, metadataUpdater, metrics);

        try (TestScanner scanner =
                new TestScanner(status, fetcher, metrics, conf, metadataUpdater)) {
            Duration timeout = Duration.ofSeconds(30);
            long beforePoll = System.nanoTime();
            assertThat(scanner.poll(timeout)).isSameAs(ScanRecords.EMPTY);
            // Starting a fresh timeout after the offset lookup would exceed this upper bound.
            assertThat(fetcher.deadlineNanos)
                    .isBetween(
                            beforePoll + timeout.toNanos(),
                            offsetLookupNanos.get() + timeout.toNanos());
        }
    }

    @Test
    void testZeroTimeoutPollResolvesEachLeaderIndependently() throws Exception {
        LatestOffsetGateway slow = new LatestOffsetGateway();
        LatestOffsetGateway fast = new LatestOffsetGateway();
        Configuration conf = new Configuration();
        TestingMetadataUpdater updater =
                TestingMetadataUpdater.builder(
                                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO))
                        .withTabletServerGateway(NODE1.id(), slow)
                        .withTabletServerGateway(NODE2.id(), fast)
                        .build();
        LogScannerStatus status = new LogScannerStatus();
        TableBucket first = new TableBucket(DATA1_TABLE_ID, 0);
        TableBucket second = new TableBucket(DATA1_TABLE_ID, 1);
        status.assignScanBuckets(Collections.singletonMap(first, LogScanner.LATEST_OFFSET));
        status.assignScanBuckets(Collections.singletonMap(second, LogScanner.LATEST_OFFSET));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetcher fetcher =
                new LogFetcher(
                        "test",
                        status,
                        conf,
                        updater,
                        metrics,
                        new RemoteFileDownloader(1),
                        LogRecordReadContext.SchemaResolution.TARGET);
        try (TestScanner scanner = new TestScanner(status, fetcher, metrics, conf, updater)) {
            fetcher.registerTable(
                    new TableScanSpec(DATA1_TABLE_INFO, null, null, Collections.emptyMap()),
                    new TestingClientSchemaGetter(
                            DATA1_TABLE_PATH, new SchemaInfo(DATA1_SCHEMA, 0), updater, conf));
            assertThat(scanner.poll(Duration.ZERO).isEmpty()).isTrue();
            assertThat(scanner.poll(Duration.ZERO).isEmpty()).isTrue();
            assertThat(slow.requests.get()).isOne();
            assertThat(fast.requests.get()).isOne();

            fast.completeOffset(second, 7L);
            ScanRecords records = scanner.poll(Duration.ZERO);
            assertThat(records.records(first)).isEmpty();
            assertThat(records.records(second)).hasSize(DATA1.size());
            assertThat(records.records(second).get(0).logOffset()).isEqualTo(7L);
            assertThat(status.allConsumed()).doesNotContainKey(first);

            status.unassignScanBuckets(Collections.singletonList(first));
            status.assignScanBuckets(Collections.singletonMap(first, 42L));
            slow.completeOffset(first, 100L);
            assertThat(status.getBucketOffset(first)).isEqualTo(42L);
        }
    }

    @Test
    void testLateOffsetResponseAfterScannerClose() throws Exception {
        LatestOffsetGateway gateway = new LatestOffsetGateway();
        TestingMetadataUpdater updater =
                TestingMetadataUpdater.builder(
                                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO))
                        .withTabletServerGateway(NODE1.id(), gateway)
                        .build();
        Configuration conf = new Configuration();
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID, 0);
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(bucket, LogScanner.LATEST_OFFSET));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetcher fetcher = new TrackingLogFetcher(status, conf, updater, metrics);
        try (TestScanner scanner = new TestScanner(status, fetcher, metrics, conf, updater)) {
            scanner.poll(Duration.ZERO);
            assertThat(gateway.requests.get()).isOne();
        }

        gateway.completeOffset(bucket, 7L);
        assertThat(status.getBucketOffset(bucket)).isNull();
    }

    private static CompletedFetch recordsFetch(
            TableBucket bucket,
            LogRecordReadContext context,
            LogScannerStatus status,
            boolean frozen)
            throws Exception {
        FetchLogResultForBucket result =
                FetchLogResultForBucket.records(
                        bucket,
                        genMemoryLogRecordsWithBaseOffset(0L, DATA1),
                        DATA1.size(),
                        -1L,
                        -1L);
        return new DefaultCompletedFetch(
                bucket,
                DATA1_TABLE_PATH,
                frozen ? result.asFrozenAndDrained(0L) : result,
                context,
                status,
                status.assignmentVersion(),
                true,
                0L,
                null);
    }

    private static TrackingLogFetcher bufferedFetcher(
            LogScannerStatus status,
            Configuration conf,
            TestingMetadataUpdater updater,
            TestingScannerMetricGroup metrics,
            LogFetchBuffer buffer) {
        LogFetchCollector collector = new LogFetchCollector(status, conf, updater);
        return new TrackingLogFetcher(status, conf, updater, metrics) {
            @Override
            public ScanRecords collectFetch() {
                return collector.collectFetch(buffer);
            }
        };
    }

    private static class LatestOffsetGateway extends TestTabletServerGateway {
        private final AtomicInteger requests = new AtomicInteger();
        private final CompletableFuture<ListOffsetsResponse> response = new CompletableFuture<>();

        private final MemoryLogRecords records;

        private LatestOffsetGateway() throws Exception {
            super(false, Collections.emptySet());
            records = genMemoryLogRecordsWithBaseOffset(7L, DATA1);
        }

        @Override
        public CompletableFuture<ListOffsetsResponse> listOffsets(ListOffsetsRequest request) {
            requests.incrementAndGet();
            return response;
        }

        void completeOffset(TableBucket bucket, long offset) {
            ListOffsetsResponse result = new ListOffsetsResponse();
            result.addBucketsResp().setBucketId(bucket.getBucket()).setOffset(offset);
            response.complete(result);
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            Map<TableBucket, FetchLogResultForBucket> result = new HashMap<>();
            getFetchLogData(request)
                    .forEach(
                            (bucket, info) -> {
                                long offset = info.getFetchOffset();
                                result.put(
                                        bucket,
                                        FetchLogResultForBucket.records(
                                                bucket,
                                                offset == 7L ? records : MemoryLogRecords.EMPTY,
                                                7L + DATA1.size(),
                                                -1L,
                                                -1L));
                            });
            return CompletableFuture.completedFuture(makeFetchLogResponse(result));
        }
    }

    private static class TestScanner extends AbstractLogScanner<ScanRecords> {
        private RuntimeException resultFailure;

        private TestScanner(
                LogScannerStatus status,
                LogFetcher fetcher,
                TestingScannerMetricGroup metrics,
                Configuration conf,
                TestingMetadataUpdater metadataUpdater) {
            super("test", status, fetcher, metrics, conf, metadataUpdater);
        }

        @Override
        protected ScanRecords emptyResult() {
            return ScanRecords.EMPTY;
        }

        @Override
        protected ScanRecords toResult(ScanRecords records) {
            if (resultFailure != null) {
                throw resultFailure;
            }
            return records;
        }

        @Override
        protected String notSubscribedMessage() {
            return "not subscribed";
        }
    }

    /** POJO whose default constructor can be configured to fail once during row conversion. */
    public static class ThrowingPojo {
        private static final AtomicBoolean FAIL_ONCE = new AtomicBoolean(false);

        public Integer a;
        public String b;

        public ThrowingPojo() {
            if (FAIL_ONCE.compareAndSet(true, false)) {
                throw new IllegalStateException("pojo failure");
            }
        }
    }

    private static class TestLogScanner extends TestScanner implements LogScanner {
        private TestLogScanner(
                LogScannerStatus status,
                LogFetcher fetcher,
                TestingScannerMetricGroup metrics,
                Configuration conf,
                TestingMetadataUpdater metadataUpdater) {
            super(status, fetcher, metrics, conf, metadataUpdater);
        }

        @Override
        public void subscribe(int bucket, long offset) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void subscribe(long partitionId, int bucket, long offset) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void subscribeFromCommittedOffset(int bucket) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void subscribeFromCommittedOffset(long partitionId, int bucket) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void unsubscribe(long partitionId, int bucket) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void unsubscribe(int bucket) {
            throw new UnsupportedOperationException();
        }
    }

    private static class TrackingLogFetcher extends LogFetcher {
        private final Map<TableBucket, Long> prefetched = new HashMap<>();
        private RuntimeException prefetchFailure;
        private Long deadlineNanos;
        private int awaitCalls;

        private TrackingLogFetcher(
                LogScannerStatus status,
                Configuration conf,
                TestingMetadataUpdater metadataUpdater,
                TestingScannerMetricGroup metrics) {
            super(
                    "test",
                    status,
                    conf,
                    metadataUpdater,
                    metrics,
                    new RemoteFileDownloader(1),
                    LogRecordReadContext.SchemaResolution.TARGET);
        }

        @Override
        public void sendFetches() {}

        @Override
        void sendFetches(Map<TableBucket, Long> offsets, Set<TableBucket> finished) {
            if (prefetchFailure != null) {
                throw prefetchFailure;
            }
            super.sendFetches(offsets, finished);
        }

        @Override
        void sendFetchRequest(
                int destination, FetchLogRequest request, Map<TableBucket, Long> offsets) {
            getFetchLogData(request)
                    .forEach((bucket, info) -> prefetched.put(bucket, info.getFetchOffset()));
        }

        @Override
        public boolean awaitNotEmpty(long deadlineNanos) {
            this.deadlineNanos = deadlineNanos;
            this.awaitCalls++;
            return false;
        }
    }
}
