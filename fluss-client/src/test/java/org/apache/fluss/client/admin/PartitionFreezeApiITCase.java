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

package org.apache.fluss.client.admin;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.ArrowScanRecords;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.MultiTableLogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.scanner.log.TypedLogScanner;
import org.apache.fluss.client.table.scanner.log.TypedScanRecords;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.exception.PartitionFrozenException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionState;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.assertProduceLogResponse;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newProduceLogRequest;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithWriterId;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests manual partition freezing independently of lake retention. */
class PartitionFreezeApiITCase extends ClientToServerITCaseBase {

    private final TablePath path = new TestTableNames().tablePath("test_db", "freeze");
    private long tableId;

    @Test
    void testFreezeDrainsRecordsAndRejectsNewWritesAndRetries() throws Exception {
        long id = createLogPartition();
        TableBucket bucket = new TableBucket(tableId, id, 0);
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
        TabletServerGateway gateway = FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leader);
        ProduceLogRequest batch =
                newProduceLogRequest(
                        tableId,
                        id,
                        0,
                        -1,
                        genMemoryLogRecordsWithWriterId(
                                Collections.singletonList(new Object[] {7, "old"}), 100L, 0, 0L));
        assertProduceLogResponse(gateway.produceLog(batch).get(), 0, 0L);

        admin.freezePartition(path, id).get();
        admin.freezePartition(path, id).get();
        try (Table table = conn.getTable(path);
                TypedLogScanner<PartitionRow> typed =
                        table.newScan().createTypedLogScanner(PartitionRow.class)) {
            AppendWriter writer = table.newAppend().createWriter();
            waitForFrozen(id);
            assertThatThrownBy(() -> writer.append(row(8, "old")).get(30, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(PartitionFrozenException.class);
            assertDrained(table, id, 7);

            typed.subscribeFromBeginning(id, 0);
            TypedScanRecords<PartitionRow> records = typed.poll(Duration.ofSeconds(10));
            assertThat(records.records(bucket)).extracting(r -> r.getValue().a).containsExactly(7);
            assertThat(records.finishedBuckets()).containsExactly(bucket);
            assertThat(typed.poll(Duration.ZERO).finishedBuckets()).isEmpty();
        }

        // Replay the exact committed batch as if the writer lost the acknowledgement.
        ProduceLogResponse replay = gateway.produceLog(batch).get();
        assertThat(replay.getBucketsRespsList().get(0).getErrorCode())
                .isEqualTo(Errors.PARTITION_FROZEN.code());
        assertThat(FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket).getLocalLogEndOffset())
                .isEqualTo(1L);
    }

    @Test
    void testEmptyFrozenPartitionSurvivesCoordinatorRestart() throws Exception {
        long id = createLogPartition();
        admin.freezePartition(path, id).get();
        FLUSS_CLUSTER_EXTENSION.stopCoordinatorServer();
        FLUSS_CLUSTER_EXTENSION.startCoordinatorServer();
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();

        // Recovery must restore the write fence without another freeze request.
        waitForFrozen(id);
        try (Connection fresh =
                        ConnectionFactory.createConnection(
                                FLUSS_CLUSTER_EXTENSION.getClientConfig());
                Table table = fresh.getTable(path)) {
            assertDrained(table, id);
        }
    }

    /** Row type for the typed log scanner. */
    public static class PartitionRow {
        public Integer a;
        public String b;
    }

    @Test
    void testEmptyCompletionSurvivesResultConversion() throws Exception {
        long id = createLogPartition();
        admin.freezePartition(path, id).get();
        waitForFrozen(id);
        TableBucket bucket = new TableBucket(tableId, id, 0);
        Duration timeout = Duration.ofSeconds(10);
        try (Table table = conn.getTable(path);
                TypedLogScanner<PartitionRow> typed =
                        table.newScan().createTypedLogScanner(PartitionRow.class);
                MultiTableLogScanner multi =
                        conn.getMultiTable().newMultiTableScan().createLogScanner();
                LogScannerImpl arrow = (LogScannerImpl) table.newScan().createLogScanner()) {
            typed.subscribeFromBeginning(id, 0);
            assertThat(typed.poll(timeout).finishedBuckets()).containsExactly(bucket);
            multi.subscribeFromBeginning(path, id, 0);
            assertThat(multi.poll(timeout).finishedBuckets()).containsExactly(bucket);
            arrow.subscribeFromBeginning(id, 0);
            try (ArrowScanRecords batch = arrow.pollRecordBatch(timeout)) {
                assertThat(batch.count()).isZero();
                assertThat(batch.finishedBuckets()).containsExactly(bucket);
                assertThat(batch.consumedUpToOffset(bucket)).isZero();
            }
        }
    }

    @Test
    void testStaleIdCannotFreezeRecreatedPartition() throws Exception {
        long original = createLogPartition();
        admin.dropPartition(path, newPartitionSpec("b", "old"), false).get();
        assertThat(createPartition()).isNotEqualTo(original);
        assertThatThrownBy(() -> admin.freezePartition(path, original).get())
                .rootCause()
                .isInstanceOf(PartitionNotExistException.class);
        assertThat(partitionInfo().getPartitionState()).isEqualTo(PartitionState.ACTIVE);
    }

    @Test
    void testFreezePrimaryKeyPartitionDrainsChangelogAndRejectsMutations() throws Exception {
        long id = createPrimaryKeyPartition();
        TableBucket bucket = new TableBucket(tableId, id, 0);

        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(7, "old", "v1")).get(30, TimeUnit.SECONDS);

            admin.freezePartition(path, id).get();
            admin.freezePartition(path, id).get();

            assertDrained(table, id, 7);
            long frozenEndOffset =
                    FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket).getLocalLogEndOffset();

            Lookuper lookuper = table.newLookup().createLookuper();
            InternalRow existing =
                    lookuper.lookup(row(7, "old")).get(30, TimeUnit.SECONDS).getSingletonRow();
            assertThat(existing).isNotNull();
            assertThat(existing.getString(2).toString()).isEqualTo("v1");

            assertThatThrownBy(() -> writer.upsert(row(8, "old", "v2")).get(30, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(PartitionFrozenException.class);
            assertThatThrownBy(() -> writer.delete(row(7, "old", "v1")).get(30, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(PartitionFrozenException.class);

            Lookuper insertLookuper = table.newLookup().enableInsertIfNotExists().createLookuper();
            assertThatThrownBy(
                            () -> insertLookuper.lookup(row(99, "old")).get(30, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(PartitionFrozenException.class);

            assertThat(lookuper.lookup(row(99, "old")).get(30, TimeUnit.SECONDS).getSingletonRow())
                    .isNull();
            assertThat(
                            FLUSS_CLUSTER_EXTENSION
                                    .waitAndGetLeaderReplica(bucket)
                                    .getLocalLogEndOffset())
                    .isEqualTo(frozenEndOffset);
        }
    }

    @Test
    void testEmptyFrozenPrimaryKeyPartitionFinishesImmediately() throws Exception {
        long id = createPrimaryKeyPartition();
        admin.freezePartition(path, id).get();

        try (Table table = conn.getTable(path)) {
            assertDrained(table, id);
        }
    }

    @Test
    void testCleanIsrFailoverPreservesReportedCompletionAndExplicitEndOffset() throws Exception {
        long id = createLogPartition();
        TableBucket bucket = new TableBucket(tableId, id, 0);
        int oldLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);

        try (Table table = conn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            writer.append(row(7, "old")).get(30, TimeUnit.SECONDS);

            admin.freezePartition(path, id).get();
            waitForFrozen(id);

            try (LogScanner scanner = createLogScanner(table)) {
                scanner.subscribeFromBeginning(id, 0);
                assertDrained(scanner, bucket, 7);
                // A new subscription to the same bucket must produce its own completion.
                scanner.subscribeFromBeginning(id, 0);
                assertDrained(scanner, bucket, 7);

                try {
                    FLUSS_CLUSTER_EXTENSION.stopTabletServer(oldLeader);
                    waitUntil(
                            () -> {
                                int currentLeader =
                                        FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
                                return currentLeader >= 0 && currentLeader != oldLeader;
                            },
                            Duration.ofSeconds(30),
                            "New ISR leader was not elected for " + bucket);

                    ScanRecords afterFailover = scanner.poll(Duration.ofSeconds(10));
                    assertThat(afterFailover.isEmpty()).isTrue();
                    assertThat(afterFailover.finishedBuckets()).isEmpty();

                    try (LogScanner atEnd = createLogScanner(table)) {
                        atEnd.subscribe(id, 0, 1L);
                        assertDrained(atEnd, bucket);
                    }

                    assertThatThrownBy(() -> writer.append(row(8, "old")).get(30, TimeUnit.SECONDS))
                            .rootCause()
                            .isInstanceOf(PartitionFrozenException.class);
                    assertThat(
                                    FLUSS_CLUSTER_EXTENSION
                                            .waitAndGetLeaderReplica(bucket)
                                            .getLocalLogEndOffset())
                            .isEqualTo(1L);
                } finally {
                    FLUSS_CLUSTER_EXTENSION.startTabletServer(oldLeader);
                }
            }
        }
    }

    private long createLogPartition() throws Exception {
        return createTableAndPartition(DATA1_SCHEMA);
    }

    private long createPrimaryKeyPartition() throws Exception {
        return createTableAndPartition(
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("c", DataTypes.STRING())
                        .primaryKey("a", "b")
                        .build());
    }

    private long createTableAndPartition(Schema schema) throws Exception {
        tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(schema)
                                .partitionedBy("b")
                                .distributedBy(1, "a")
                                .logFormat(LogFormat.ARROW)
                                .build(),
                        true);
        return createPartition();
    }

    private long createPartition() throws Exception {
        admin.createPartition(path, newPartitionSpec("b", "old"), false).get();
        long id = partitionInfo().getPartitionId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, id);
        return id;
    }

    private PartitionInfo partitionInfo() throws Exception {
        return admin.listPartitionInfos(path).get(30, TimeUnit.SECONDS).get(0);
    }

    private void waitForFrozen(long id) {
        waitUntil(
                () -> {
                    PartitionInfo info = partitionInfo();
                    assertThat(info.getPartitionId()).isEqualTo(id);
                    return info.getPartitionState() == PartitionState.FROZEN;
                },
                Duration.ofMinutes(1),
                Duration.ofMillis(100),
                "Partition did not reach FROZEN: " + id);
    }

    private void assertDrained(Table table, long id, Integer... expected) throws Exception {
        TableBucket bucket = new TableBucket(tableId, id, 0);
        try (LogScanner scanner = createLogScanner(table)) {
            scanner.subscribeFromBeginning(id, 0);
            assertDrained(scanner, bucket, expected);
        }
    }

    private void assertDrained(LogScanner scanner, TableBucket bucket, Integer... expected) {
        List<Integer> values = new ArrayList<>();
        waitUntil(
                () -> {
                    ScanRecords records = scanner.poll(Duration.ofMillis(200));
                    for (ScanRecord record : records) {
                        values.add(record.getRow().getInt(0));
                    }
                    if (records.finishedBuckets().isEmpty()) {
                        return false;
                    }
                    assertThat(records.finishedBuckets()).containsExactly(bucket);
                    assertThat(records.consumedUpToOffset(bucket)).isNotNull();
                    return true;
                },
                Duration.ofSeconds(30),
                "Frozen bucket did not finish: " + bucket);
        assertThat(values).containsExactly(expected);
        assertThat(scanner.poll(Duration.ZERO).finishedBuckets()).isEmpty();
    }
}
