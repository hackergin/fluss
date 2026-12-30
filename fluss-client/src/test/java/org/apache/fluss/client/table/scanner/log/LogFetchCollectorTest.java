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

import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.record.TestData.TEST_SCHEMA_GETTER;
import static org.apache.fluss.testutils.DataTestUtils.createBasicMemoryLogRecords;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link LogFetchCollector}. */
public class LogFetchCollectorTest {
    private LogScannerStatus logScannerStatus;
    private LogFetchBuffer logFetchBuffer;
    private LogFetchCollector logFetchCollector;
    private LogRecordReadContext readContext;

    @BeforeEach
    void setup() {
        MetadataUpdater metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        Map<TableBucket, Long> scanBuckets = new HashMap<>();
        scanBuckets.put(new TableBucket(DATA1_TABLE_ID, 0), 0L);
        scanBuckets.put(new TableBucket(DATA1_TABLE_ID, 1), 0L);
        scanBuckets.put(new TableBucket(DATA1_TABLE_ID, 2), 0L);
        logScannerStatus = new LogScannerStatus();
        logScannerStatus.assignScanBuckets(scanBuckets);
        logFetchBuffer = new LogFetchBuffer();
        logFetchCollector =
                new LogFetchCollector(logScannerStatus, new Configuration(), metadataUpdater);
        readContext =
                LogRecordReadContext.createArrowReadContext(
                        DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
    }

    @AfterEach
    void afterEach() {
        if (readContext != null) {
            readContext.close();
            readContext = null;
        }
    }

    @Test
    void testCompletionWaitsForBufferedRecordsAndIsReportedOnce() throws Exception {
        TableBucket bucket = keepOnlyFirstBucket();
        logFetchCollector =
                new LogFetchCollector(
                        logScannerStatus,
                        new Configuration()
                                .set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 3),
                        new TestingMetadataUpdater(
                                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO)));
        logFetchBuffer.add(
                makeCompletedFetch(
                        bucket,
                        FetchLogResultForBucket.records(
                                        bucket,
                                        genMemoryLogRecordsByObject(DATA1.subList(0, 6)),
                                        6L,
                                        -1L,
                                        -1L)
                                .asFrozenAndDrained(0L),
                        0L));

        ScanRecords first = collectSuccessfulPoll();
        assertThat(first.count()).isEqualTo(3);
        assertThat(first.finishedBuckets()).isEmpty();
        ScanRecords second = collectSuccessfulPoll();
        assertThat(second.count()).isEqualTo(3);
        assertThat(second.finishedBuckets()).isEmpty();
        ScanRecords end = collectSuccessfulPoll();
        assertThat(end.isEmpty()).isTrue();
        assertThat(end.finishedBuckets()).containsExactly(bucket);
        assertThat(end.consumedUpToOffset(bucket)).isEqualTo(6L);
        assertThat(logScannerStatus.allConsumed().get(bucket).getOffset()).isEqualTo(6L);
        assertThat(logScannerStatus.fetchableBuckets(ignored -> true)).doesNotContain(bucket);
        ScanRecords later = collectSuccessfulPoll();
        assertThat(later.hasProgress()).isFalse();
        assertThat(later.finishedBuckets()).isEmpty();
    }

    @Test
    void testEmptyFrozenBucketIgnoresStaleFetchAfterResubscription() {
        TableBucket bucket = keepOnlyFirstBucket();
        CompletedFetch stale = emptyFrozenFetch(bucket);
        logScannerStatus.assignScanBuckets(Collections.singletonMap(bucket, 0L));
        logFetchBuffer.add(stale);
        ScanRecords discarded = collectSuccessfulPoll();
        assertThat(discarded.hasProgress()).isFalse();
        assertThat(discarded.finishedBuckets()).isEmpty();

        logFetchBuffer.add(emptyFrozenFetch(bucket));
        ScanRecords completed = collectSuccessfulPoll();
        assertThat(completed.consumedUpToOffset(bucket)).isZero();
        assertThat(completed.finishedBuckets()).containsExactly(bucket);

        logScannerStatus.assignScanBuckets(Collections.singletonMap(bucket, 0L));
        assertThat(logScannerStatus.fetchableBuckets(ignored -> true)).contains(bucket);
        logFetchBuffer.add(emptyFrozenFetch(bucket));
        ScanRecords resubscribed = collectSuccessfulPoll();
        assertThat(resubscribed.finishedBuckets()).containsExactly(bucket);
    }

    @Test
    void testEachPollReportsOnlyNewlyFinishedBuckets() {
        TableBucket first = new TableBucket(DATA1_TABLE_ID, 0);
        TableBucket second = new TableBucket(DATA1_TABLE_ID, 1);
        TableBucket third = new TableBucket(DATA1_TABLE_ID, 2);
        logFetchBuffer.add(emptyFrozenFetch(first));
        logFetchBuffer.add(emptyFrozenFetch(second));
        ScanRecords initial = collectSuccessfulPoll();
        assertThat(initial.finishedBuckets()).containsExactlyInAnyOrder(first, second);
        assertThat(logScannerStatus.allBucketsFinished()).isFalse();

        logScannerStatus.unassignScanBuckets(Collections.singletonList(third));
        assertThat(logScannerStatus.allBucketsFinished()).isTrue();
        logScannerStatus.assignFromCommittedOffset(third);
        assertThat(logScannerStatus.allBucketsFinished()).isFalse();
        logScannerStatus.assignScanBuckets(
                Collections.singletonMap(third, LogScanner.LATEST_OFFSET));
        assertThat(logScannerStatus.allBucketsFinished()).isFalse();
        logScannerStatus.assignScanBuckets(Collections.singletonMap(third, 0L));
        logFetchBuffer.add(emptyFrozenFetch(third));
        ScanRecords next = collectSuccessfulPoll();
        assertThat(next.finishedBuckets()).containsExactly(third);
        assertThat(logScannerStatus.allBucketsFinished()).isTrue();

        logScannerStatus.unassignScanBuckets(Arrays.asList(first, second, third));
        assertThat(initial.finishedBuckets()).containsExactlyInAnyOrder(first, second);
        assertThat(logScannerStatus.allBucketsFinished()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 5L})
    void testEmptyFrozenBucketResolvesEarliestSentinel(long startOffset) {
        TableBucket bucket = keepOnlyFirstBucket();
        logScannerStatus.assignScanBuckets(
                Collections.singletonMap(bucket, LogScanner.EARLIEST_OFFSET));
        FetchLogResultForBucket result =
                FetchLogResultForBucket.empty(bucket, startOffset, -1L)
                        .asFrozenAndDrained(startOffset);
        logFetchBuffer.add(makeCompletedFetch(bucket, result, LogScanner.EARLIEST_OFFSET));
        ScanRecords completed = collectSuccessfulPoll();
        assertThat(completed.finishedBuckets()).containsExactly(bucket);
        assertThat(completed.consumedUpToOffset(bucket)).isEqualTo(startOffset);
    }

    @Test
    void testEmptyResponseCannotSkipNonemptyFrozenLogFromEarliest() {
        TableBucket bucket = keepOnlyFirstBucket();
        logScannerStatus.assignScanBuckets(
                Collections.singletonMap(bucket, LogScanner.EARLIEST_OFFSET));
        logFetchBuffer.add(
                makeCompletedFetch(
                        bucket,
                        FetchLogResultForBucket.empty(bucket, 5L, -1L).asFrozenAndDrained(0L),
                        LogScanner.EARLIEST_OFFSET));
        ScanRecords result = collectSuccessfulPoll();
        assertThat(result.records(bucket)).isEmpty();
        assertThat(result.finishedBuckets()).isEmpty();
        assertThat(result.hasProgress()).isFalse();
        assertThat(result.consumedUpToOffset(bucket)).isNull();
        assertThat(logScannerStatus.getBucketOffset(bucket)).isEqualTo(LogScanner.EARLIEST_OFFSET);
        assertThat(logScannerStatus.fetchableBuckets(ignored -> true)).contains(bucket);
    }

    @Test
    void testConsecutiveResponsesUseThePositionFromThisPoll() {
        TableBucket bucket = keepOnlyFirstBucket();
        logFetchBuffer.add(
                makeCompletedFetch(bucket, FetchLogResultForBucket.empty(bucket, 10L, 5L), 0L));
        logFetchBuffer.add(
                makeCompletedFetch(
                        bucket,
                        FetchLogResultForBucket.empty(bucket, 10L, 10L).asFrozenAndDrained(0L),
                        5L));

        ScanRecords result = logFetchCollector.collectFetch(logFetchBuffer);
        assertThat(result.consumedUpToOffset(bucket)).isEqualTo(10L);
        assertThat(result.finishedBuckets()).containsExactly(bucket);
        assertThat(logScannerStatus.getBucketOffset(bucket)).isZero();
    }

    @Test
    void testFilteredFetchFinishesOnlyAtTheDrainedHighWatermark() {
        TableBucket bucket = keepOnlyFirstBucket();
        logFetchBuffer.add(
                makeCompletedFetch(
                        bucket,
                        FetchLogResultForBucket.empty(bucket, 10L, 5L).asFrozenAndDrained(0L),
                        0L));
        ScanRecords partial = collectSuccessfulPoll();
        assertThat(partial.consumedUpToOffset(bucket)).isEqualTo(5L);
        assertThat(partial.finishedBuckets()).isEmpty();

        logFetchBuffer.add(
                makeCompletedFetch(
                        bucket,
                        FetchLogResultForBucket.empty(bucket, 10L, 10L).asFrozenAndDrained(0L),
                        5L));
        ScanRecords end = collectSuccessfulPoll();
        assertThat(end.consumedUpToOffset(bucket)).isEqualTo(10L);
        assertThat(end.finishedBuckets()).containsExactly(bucket);
    }

    @Test
    void testFilteredRecordsCanCompleteWithoutRows() throws Exception {
        TableBucket bucket = keepOnlyFirstBucket();
        logFetchCollector.setRecordFilter((ignored, record) -> false);
        logFetchBuffer.add(
                makeCompletedFetch(
                        bucket,
                        FetchLogResultForBucket.records(
                                        bucket, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L)
                                .asFrozenAndDrained(0L),
                        0L));
        ScanRecords end = collectSuccessfulPoll();
        assertThat(end.isEmpty()).isTrue();
        assertThat(end.finishedBuckets()).containsExactly(bucket);
        assertThat(end.consumedUpToOffset(bucket)).isEqualTo(10L);
    }

    @Test
    void testOneCompletedBucketDoesNotInvalidateOtherBuckets() throws Exception {
        TableBucket completed = new TableBucket(DATA1_TABLE_ID, 0);
        TableBucket active = new TableBucket(DATA1_TABLE_ID, 1);
        logFetchBuffer.add(emptyFrozenFetch(completed));
        logFetchBuffer.add(
                makeCompletedFetch(
                        active,
                        FetchLogResultForBucket.records(
                                active, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L),
                        0L));
        ScanRecords result = collectSuccessfulPoll();
        assertThat(result.finishedBuckets()).containsExactly(completed);
        assertThat(logScannerStatus.allBucketsFinished()).isFalse();
        assertThat(result.records(active)).hasSize(10);
        assertThat(logScannerStatus.getBucketOffset(active)).isEqualTo(10L);
        assertThat(logScannerStatus.fetchableBuckets(ignored -> true))
                .contains(active)
                .doesNotContain(completed);
    }

    @Test
    void testFilteredRecordsRespectPollLimitAndAdvanceOffsets() throws Exception {
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID, 0);
        logFetchCollector =
                new LogFetchCollector(
                        logScannerStatus,
                        new Configuration()
                                .set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 3),
                        new TestingMetadataUpdater(
                                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO)));
        CompletedFetch fetch =
                makeCompletedFetch(
                        bucket,
                        FetchLogResultForBucket.records(
                                bucket, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L),
                        0L);
        logFetchBuffer.add(fetch);
        logFetchCollector.setRecordFilter((ignored, record) -> false);
        ScanRecords first = collectSuccessfulPoll();
        assertThat(first.records(bucket)).isEmpty();
        assertThat(first.consumedUpToOffset(bucket)).isEqualTo(3L);
        assertThat(first.hasProgress()).isTrue();
        assertThat(logScannerStatus.getBucketOffset(bucket)).isEqualTo(3L);

        logFetchCollector.setRecordFilter(null);
        ScanRecords second = collectSuccessfulPoll();
        assertThat(second.records(bucket))
                .extracting(ScanRecord::logOffset)
                .containsExactly(3L, 4L, 5L);
        assertThat(second.consumedUpToOffset(bucket)).isEqualTo(6L);
    }

    @Test
    void testNormal() throws Exception {
        long fetchOffset = 0L;
        int bucketId = 0; // records for 0-10.
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, bucketId);
        FetchLogResultForBucket resultForBucket0 =
                FetchLogResultForBucket.records(
                        tb, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L);
        CompletedFetch completedFetch = makeCompletedFetch(tb, resultForBucket0, fetchOffset);

        // Validate that the buffer is empty until after we add the fetch data.
        assertThat(logFetchBuffer.isEmpty()).isTrue();
        logFetchBuffer.add(completedFetch);
        assertThat(logFetchBuffer.isEmpty()).isFalse();

        // Validate that the completed fetch isn't initialized just because we add it to the buffer
        assertThat(completedFetch.isInitialized()).isFalse();

        // Fetch the data and validate that we get all the records we want back.
        ScanRecords bucketAndRecords = collectSuccessfulPoll();
        assertThat(bucketAndRecords.buckets().size()).isEqualTo(1);
        assertThat(bucketAndRecords.records(tb).size()).isEqualTo(10);

        // When we collected the data from the buffer, this will cause the completed fetch to get
        // initialized.
        assertThat(completedFetch.isInitialized()).isTrue();

        assertThat(completedFetch.isConsumed()).isTrue();

        assertThat(logFetchBuffer.isEmpty()).isTrue();
        assertThat(logFetchBuffer.peek()).isNull();
        assertThat(logFetchBuffer.poll()).isNull();

        // However, while the queue is "empty", the next-in-line fetch is actually still in the
        // buffer.
        assertThat(logFetchBuffer.nextInLineFetch()).isNotNull();

        // Validate that the next fetch position has been updated to point to the record after our
        // last fetched record.
        assertThat(logScannerStatus.getBucketOffset(tb)).isEqualTo(10L);

        // Now attempt to collect more records from the fetch buffer.
        bucketAndRecords = collectSuccessfulPoll();
        assertThat(bucketAndRecords.buckets().size()).isEqualTo(0);
    }

    @Test
    void testCollectAfterUnassign() throws Exception {
        TableBucket tb1 = new TableBucket(DATA1_TABLE_ID, 1L, 1);
        TableBucket tb2 = new TableBucket(DATA1_TABLE_ID, 1L, 2);
        Map<TableBucket, Long> scanBuckets = new HashMap<>();
        scanBuckets.put(tb1, 0L);
        scanBuckets.put(tb2, 0L);
        logScannerStatus.assignScanBuckets(scanBuckets);

        FetchLogResultForBucket resultForBucket1 =
                FetchLogResultForBucket.records(
                        tb1, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L);
        FetchLogResultForBucket resultForBucket2 =
                FetchLogResultForBucket.records(
                        tb2, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L);
        CompletedFetch completedFetch1 = makeCompletedFetch(tb1, resultForBucket1, 0L);
        CompletedFetch completedFetch2 = makeCompletedFetch(tb2, resultForBucket2, 0L);

        logFetchBuffer.add(completedFetch1);
        logFetchBuffer.add(completedFetch2);

        // unassign bucket 2
        logScannerStatus.unassignScanBuckets(Collections.singletonList(tb2));

        ScanRecords bucketAndRecords = logFetchCollector.collectFetch(logFetchBuffer);
        // should only contain records for bucket 1
        assertThat(bucketAndRecords.buckets()).containsExactly(tb1);

        // collect again, should be empty
        bucketAndRecords = logFetchCollector.collectFetch(logFetchBuffer);
        assertThat(bucketAndRecords.buckets().size()).isEqualTo(0);
    }

    @Test
    void testTotalBytesRead() throws Exception {
        TableBucket tb1 = new TableBucket(DATA1_TABLE_ID, 1L, 1);
        TableBucket tb2 = new TableBucket(DATA1_TABLE_ID, 1L, 2);
        Map<TableBucket, Long> scanBuckets = new HashMap<>();
        scanBuckets.put(tb1, 0L);
        scanBuckets.put(tb2, 0L);
        logScannerStatus.assignScanBuckets(scanBuckets);

        CompletedFetch completedFetch1 =
                makeCompletedFetch(
                        tb1,
                        FetchLogResultForBucket.records(
                                tb1, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L),
                        0L);
        CompletedFetch completedFetch2 =
                makeCompletedFetch(
                        tb2,
                        FetchLogResultForBucket.records(
                                tb2, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L),
                        0L);

        logFetchBuffer.add(completedFetch1);
        logFetchBuffer.add(completedFetch2);

        ScanRecords scanRecords = logFetchCollector.collectFetch(logFetchBuffer);

        // Both fetches should be fully consumed
        assertThat(completedFetch1.isConsumed()).isTrue();
        assertThat(completedFetch2.isConsumed()).isTrue();

        // Compute the expected per-record size from the batch-level average
        // (Arrow format records use batch.sizeInBytes() / recordCount as fallback)
        MemoryLogRecords expectedData = genMemoryLogRecordsByObject(DATA1);
        int expectedPerRecordSize = 0;
        int expectedRecordCount = 0;
        for (LogRecordBatch batch : expectedData.batches()) {
            expectedPerRecordSize = batch.sizeInBytes() / batch.getRecordCount();
            expectedRecordCount += batch.getRecordCount();
        }
        // Two fetches with the same data
        long expectedTotal = (long) expectedPerRecordSize * expectedRecordCount * 2;

        long totalBytesRead = 0;
        for (ScanRecord record : scanRecords) {
            assertThat(record.getSizeInBytes()).isEqualTo(expectedPerRecordSize);
            totalBytesRead += record.getSizeInBytes();
        }
        assertThat(totalBytesRead).isEqualTo(expectedTotal);
    }

    @Test
    void testShouldContinueConsumeSameCompletedFetchAcrossPolls() throws Exception {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 2);
        MetadataUpdater metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        LogFetchCollector collector =
                new LogFetchCollector(logScannerStatus, conf, metadataUpdater);

        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 0);
        FetchLogResultForBucket result =
                FetchLogResultForBucket.records(
                        tb, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L);
        CompletedFetch completedFetch = makeCompletedFetch(tb, result, 0L);
        logFetchBuffer.add(completedFetch);

        ScanRecords firstPoll = collectSuccessfulPoll(collector);
        assertThat(firstPoll.records(tb).size()).isEqualTo(2);
        assertThat(logScannerStatus.getBucketOffset(tb)).isEqualTo(2L);
        assertThat(logScannerStatus.recordsLag()).isEqualTo(8L);
        assertThat(completedFetch.isConsumed()).isFalse();

        ScanRecords secondPoll = collectSuccessfulPoll(collector);
        assertThat(secondPoll.records(tb).size()).isEqualTo(2);
        assertThat(logScannerStatus.getBucketOffset(tb)).isEqualTo(4L);
        assertThat(logScannerStatus.recordsLag()).isEqualTo(6L);
        assertThat(completedFetch.isConsumed()).isFalse();

        // A new subscription at the same offset must discard the rest of the old fetch.
        logScannerStatus.assignScanBuckets(Collections.singletonMap(tb, 4L));
        assertThat(collectSuccessfulPoll(collector).hasProgress()).isFalse();
        assertThat(logScannerStatus.getBucketOffset(tb)).isEqualTo(4L);
        assertThat(completedFetch.isConsumed()).isTrue();
    }

    @Test
    void testFilteredEmptyResponseAdvancesOffset() {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 2);
        MetadataUpdater metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        LogFetchCollector collector =
                new LogFetchCollector(logScannerStatus, conf, metadataUpdater);

        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        FetchLogResultForBucket filteredEmpty = FetchLogResultForBucket.empty(tb, 10L, 20L);
        CompletedFetch completedFetch = makeCompletedFetch(tb, filteredEmpty, 0L);
        logFetchBuffer.add(completedFetch);

        ScanRecords scanRecords = collectSuccessfulPoll(collector);
        assertThat(scanRecords.records(tb)).isEmpty();
        assertThat(logScannerStatus.getBucketOffset(tb)).isEqualTo(20L);
        assertThat(completedFetch.isConsumed()).isTrue();
        // Empty record list, but bucket exposed via buckets() with an advanced consumedUpToOffset.
        assertThat(scanRecords.buckets()).contains(tb);
        assertThat(scanRecords.consumedUpToOffset(tb)).isEqualTo(20L);
    }

    @Test
    void testCollectFetchSkipsLeaderNotAvailable() throws Exception {
        TableBucket failedBucket = new TableBucket(DATA1_TABLE_ID, 0);
        TableBucket healthyBucket = new TableBucket(DATA1_TABLE_ID, 1);
        CompletedFetch failedFetch =
                makeCompletedFetch(
                        failedBucket,
                        FetchLogResultForBucket.error(
                                failedBucket,
                                new ApiError(
                                        Errors.LEADER_NOT_AVAILABLE_EXCEPTION, "mock fetch error")),
                        0L);
        CompletedFetch healthyFetch =
                makeCompletedFetch(
                        healthyBucket,
                        FetchLogResultForBucket.records(
                                healthyBucket, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L),
                        0L);
        logFetchBuffer.add(failedFetch);
        logFetchBuffer.add(healthyFetch);

        ScanRecords scanRecords = logFetchCollector.collectFetch(logFetchBuffer);

        assertThat(scanRecords.buckets()).containsExactly(healthyBucket);
        assertThat(scanRecords.records(healthyBucket)).hasSize(10);
        assertThat(logFetchBuffer.isEmpty()).isTrue();
    }

    @Test
    void testCollectFetchFailsOnInvalidBucketRouting() {
        // The bucket count of a table or partition never changes, so a routing mismatch is a
        // contract violation rather than stale metadata, and must not be retried silently.
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 0);
        logFetchBuffer.add(
                makeCompletedFetch(
                        tb,
                        FetchLogResultForBucket.error(
                                tb,
                                new ApiError(Errors.INVALID_BUCKET_ROUTING, "mock fetch error")),
                        0L));

        assertThatThrownBy(() -> logFetchCollector.collectFetch(logFetchBuffer))
                .isInstanceOf(FetchException.class)
                .hasMessageContaining("INVALID_BUCKET_ROUTING");
    }

    private ScanRecords collectSuccessfulPoll() {
        return collectSuccessfulPoll(logFetchCollector);
    }

    private ScanRecords collectSuccessfulPoll(LogFetchCollector collector) {
        long version = logScannerStatus.assignmentVersion();
        ScanRecords records = collector.collectFetch(logFetchBuffer);
        logScannerStatus.completePoll(
                records.consumedUpToOffsets(), records.finishedBuckets(), version);
        return records;
    }

    private TableBucket keepOnlyFirstBucket() {
        logScannerStatus.unassignScanBuckets(
                Arrays.asList(
                        new TableBucket(DATA1_TABLE_ID, 1), new TableBucket(DATA1_TABLE_ID, 2)));
        return new TableBucket(DATA1_TABLE_ID, 0);
    }

    private CompletedFetch emptyFrozenFetch(TableBucket bucket) {
        return makeCompletedFetch(
                bucket, FetchLogResultForBucket.empty(bucket, 0L, -1L).asFrozenAndDrained(0L), 0L);
    }

    private DefaultCompletedFetch makeCompletedFetch(
            TableBucket tableBucket, FetchLogResultForBucket resultForBucket, long offset) {
        return new DefaultCompletedFetch(
                tableBucket,
                DATA1_TABLE_PATH,
                resultForBucket,
                readContext,
                logScannerStatus,
                logScannerStatus.assignmentVersion(),
                true,
                offset,
                null);
    }

    @Test
    void testCollectDrainsDiscardedFetch() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 0);
        CompletedFetch completedFetch =
                makeCompletedFetch(
                        tb,
                        FetchLogResultForBucket.records(
                                tb, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L),
                        0L);
        logFetchBuffer.add(completedFetch);
        logScannerStatus.unassignScanBuckets(Collections.singletonList(tb));

        ScanRecords records = logFetchCollector.collectFetch(logFetchBuffer);

        assertThat(records.buckets()).isEmpty();
        assertThat(completedFetch.isConsumed()).isTrue();
    }

    @Test
    void testUpdateBeforeAndAfterNeverSplitAcrossPolls() throws Exception {
        // Create records: INSERT, UPDATE_BEFORE, UPDATE_AFTER, INSERT
        // With maxPollRecords=1, the fix should still return -U/+U together.
        List<ChangeType> changeTypes =
                Arrays.asList(
                        ChangeType.INSERT,
                        ChangeType.UPDATE_BEFORE,
                        ChangeType.UPDATE_AFTER,
                        ChangeType.INSERT);
        List<Object[]> objects = DATA1.subList(0, 4);
        MemoryLogRecords records =
                createBasicMemoryLogRecords(
                        DATA1_ROW_TYPE,
                        DEFAULT_SCHEMA_ID,
                        0L,
                        System.currentTimeMillis(),
                        LogRecordBatch.CURRENT_LOG_MAGIC_VALUE,
                        org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID,
                        org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE,
                        changeTypes,
                        objects,
                        LogFormat.ARROW,
                        ArrowCompressionInfo.DEFAULT_COMPRESSION);

        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1);
        MetadataUpdater metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        LogFetchCollector collector =
                new LogFetchCollector(logScannerStatus, conf, metadataUpdater);

        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 0);
        FetchLogResultForBucket result = FetchLogResultForBucket.records(tb, records, 4L, -1L, -1L);
        CompletedFetch completedFetch = makeCompletedFetch(tb, result, 0L);
        logFetchBuffer.add(completedFetch);

        // Poll 1: should get 1 INSERT record (maxPollRecords=1)
        ScanRecords poll1 = collectSuccessfulPoll(collector);
        List<ScanRecord> records1 = poll1.records(tb);
        assertThat(records1).hasSize(1);
        assertThat(records1.get(0).getChangeType()).isEqualTo(ChangeType.INSERT);

        // Poll 2: should get 2 records (-U and +U together) even though maxPollRecords=1,
        // because -U/+U must never be split.
        ScanRecords poll2 = collectSuccessfulPoll(collector);
        List<ScanRecord> records2 = poll2.records(tb);
        assertThat(records2).hasSize(2);
        assertThat(records2.get(0).getChangeType()).isEqualTo(ChangeType.UPDATE_BEFORE);
        assertThat(records2.get(1).getChangeType()).isEqualTo(ChangeType.UPDATE_AFTER);

        // Poll 3: should get the last INSERT record
        ScanRecords poll3 = collectSuccessfulPoll(collector);
        List<ScanRecord> records3 = poll3.records(tb);
        assertThat(records3).hasSize(1);
        assertThat(records3.get(0).getChangeType()).isEqualTo(ChangeType.INSERT);
    }
}
