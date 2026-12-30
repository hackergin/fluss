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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.PartitionFrozenException;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.utils.ServerRpcMessageUtils;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.lake.LakeTableHelper;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PA_2024;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithWriterId;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests write fencing and the frozen log boundary reported by a bucket leader. */
class FrozenPartitionTest extends ReplicaTestBase {
    @ParameterizedTest(name = "withRecords = {0}")
    @ValueSource(booleans = {false, true})
    void testFreezeReportsLogOffsetAndRejectsAppends(boolean withRecords) throws Exception {
        TableBucket bucket = makeTableBucket(true);
        makeLogTableAsLeader(bucket, true);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        long expectedOffset = 0;
        if (withRecords) {
            replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
            expectedOffset = replica.getLocalLogEndOffset();
            assertThat(expectedOffset).isPositive();
            replica.getLogTablet().updateLakeLogEndOffset(expectedOffset - 1);
        }

        assertThat(replica.getFreezeResult().getFrozenLogEndOffset()).isNull();
        assertThat(notifyLeader(bucket, true)).isEqualTo(expectedOffset);
        assertThat(notifyLeader(bucket, false)).isNull();
        assertThatThrownBy(
                        () -> replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1))
                .isInstanceOf(PartitionFrozenException.class);

        assertThat(notifyRole(bucket, LeaderAndIsr.NO_LEADER, INITIAL_LEADER_EPOCH + 1, false))
                .isNull();
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 5L})
    void testEmptyFrozenBucketReportsCompletion(long startOffset) throws Exception {
        TableBucket bucket = makeTableBucket(true);
        makeLogTableAsLeader(bucket, true);
        if (startOffset > 0) {
            replicaManager.getReplicaOrException(bucket).truncateFullyAndStartAt(startOffset);
        }
        assertThat(notifyLeader(bucket, true)).isEqualTo(startOffset);
        FetchLogResultForBucket result =
                fetch(bucket, new FetchParams(-1, 1024), FetchParams.FETCH_FROM_EARLIEST_OFFSET);
        assertThat(result.getHighWatermark()).isEqualTo(startOffset);
        assertThat(result.isFrozenAndDrained()).isTrue();
        assertThat(
                        ServerRpcMessageUtils.makeFetchLogResponse(
                                        Collections.singletonMap(bucket, result))
                                .getTablesRespsList()
                                .get(0)
                                .getBucketsRespsList()
                                .get(0)
                                .getLogStartOffset())
                .isEqualTo(startOffset);
    }

    @Test
    void testFrozenBucketDrainsAfterFollowerCatchesUp() throws Exception {
        TableBucket bucket = makeTableBucket(true);
        int follower = TABLET_SERVER_ID + 1;
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, follower);
        makeLogTableAsLeader(bucket, replicas, replicas, true);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        replica.appendRecordsToLeader(genMemoryLogRecordsWithWriterId(DATA1, 100L, 0, 0L), 1);
        long end = replica.getLocalLogEndOffset();
        assertThat(
                        notifyRole(
                                DATA1_PHYSICAL_TABLE_PATH_PA_2024,
                                bucket,
                                TABLET_SERVER_ID,
                                INITIAL_LEADER_EPOCH,
                                true,
                                replicas))
                .isEqualTo(end);
        assertThat(replica.getLogHighWatermark()).isLessThan(end);
        assertThat(fetch(bucket, new FetchParams(-1, 1024), 0).isFrozenAndDrained()).isFalse();
        assertThatThrownBy(
                        () ->
                                replica.appendRecordsToLeader(
                                        genMemoryLogRecordsWithWriterId(DATA1, 100L, 0, 0L), 1))
                .isInstanceOf(PartitionFrozenException.class);

        fetch(bucket, new FetchParams(follower, 1024), end);
        assertThat(replica.getLogHighWatermark()).isEqualTo(end);
        assertThat(replica.frozenLogStartOffsetAt(0)).isEqualTo(-1L);
        assertThat(fetch(bucket, new FetchParams(follower, 1024), end).isFrozenAndDrained())
                .isFalse();
        FetchLogResultForBucket result = fetch(bucket, new FetchParams(-1, 1024), 0);
        assertThat(result.isFrozenAndDrained()).isTrue();
        assertThat(result.getHighWatermark()).isEqualTo(end);
    }

    private FetchLogResultForBucket fetch(TableBucket bucket, FetchParams params, long offset) {
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                params,
                Collections.singletonMap(
                        bucket, new FetchReqInfo(bucket.getTableId(), offset, 1024)),
                null,
                response::complete);
        assertThat(response).isDone();
        FetchLogResultForBucket result = response.join().get(bucket);
        assertThat(result.failed()).isFalse();
        return result;
    }

    @Test
    void testFreezeRefreshesLakeSnapshotOnlyWhenActivatingLeader() throws Exception {
        TablePath tablePath = TablePath.of("test_db", "freeze_current_leader_lake_snapshot");
        Configuration lakeConfig = new Configuration();
        lakeConfig.set(ConfigOptions.TABLE_DATALAKE_ENABLED, true);
        lakeConfig.set(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.PAIMON);
        long tableId =
                registerTableInZkClient(
                        tablePath,
                        DATA1_SCHEMA,
                        2998234L,
                        Collections.emptyList(),
                        lakeConfig.toMap());
        TableBucket bucket = new TableBucket(tableId, 0);
        PhysicalTablePath path = PhysicalTablePath.of(tablePath);
        notifyRole(path, bucket, TABLET_SERVER_ID, INITIAL_LEADER_EPOCH, false);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        long logEndOffset = replica.getLocalLogEndOffset();

        // Publish lake progress without delivering its notification to the existing leader.
        new LakeTableHelper(zkClient)
                .registerLakeTableSnapshotV1(
                        tableId,
                        new LakeTableSnapshot(1L, Collections.singletonMap(bucket, logEndOffset)));

        assertThat(notifyRole(path, bucket, TABLET_SERVER_ID, INITIAL_LEADER_EPOCH, true))
                .isEqualTo(logEndOffset);
        assertThat(replica.getLogTablet().getLakeTableSnapshotId()).isEqualTo(-1L);

        assertThat(notifyRole(path, bucket, TABLET_SERVER_ID, INITIAL_LEADER_EPOCH + 1, true))
                .isEqualTo(logEndOffset);
        assertThat(replica.getLogTablet().getLakeTableSnapshotId()).isEqualTo(1L);
    }

    @Test
    void testEmptyFrozenPrimaryKeyBucketReportsCompletion() throws Exception {
        TableBucket bucket = makeTableBucket(true, true);
        makeKvTableAsLeader(bucket, DATA1_TABLE_PATH_PK, INITIAL_LEADER_EPOCH, true);
        assertThat(notifyLeader(bucket, true)).isZero();
        FetchLogResultForBucket result = fetch(bucket, new FetchParams(-1, 1024), 0);
        assertThat(result.getHighWatermark()).isZero();
        assertThat(result.isFrozenAndDrained()).isTrue();
    }

    @Test
    void testFrozenPrimaryKeyPartitionRejectsUpserts() throws Exception {
        TableBucket bucket = makeTableBucket(true, true);
        int follower = TABLET_SERVER_ID + 1;
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, follower);
        makeKvTableAsLeader(
                bucket, DATA1_TABLE_PATH_PK, replicas, replicas, INITIAL_LEADER_EPOCH, true);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        replica.putRecordsToLeader(
                genKvRecordBatch(Tuple2.of("k", new Object[] {1, "a"})),
                null,
                MergeMode.DEFAULT,
                1);
        long end = replica.getLocalLogEndOffset();
        assertThat(end).isPositive();
        assertThat(
                        notifyRole(
                                DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024,
                                bucket,
                                TABLET_SERVER_ID,
                                INITIAL_LEADER_EPOCH,
                                true,
                                replicas))
                .isEqualTo(end);
        assertThat(replica.getLogHighWatermark()).isLessThan(end);
        assertThat(fetch(bucket, new FetchParams(-1, 1024), 0).isFrozenAndDrained()).isFalse();
        assertThatThrownBy(
                        () ->
                                replica.putRecordsToLeader(
                                        genKvRecordBatch(Tuple2.of("k", new Object[] {2, "b"})),
                                        null,
                                        MergeMode.DEFAULT,
                                        1))
                .isInstanceOf(PartitionFrozenException.class);

        fetch(bucket, new FetchParams(follower, 1024), end);
        // Primary key buckets advance HW asynchronously after KV pre-write flush completes.
        waitUntil(
                () -> replica.getLogHighWatermark() == end,
                Duration.ofSeconds(10),
                "High watermark did not advance to frozen end offset " + end);
        assertThat(fetch(bucket, new FetchParams(follower, 1024), end).isFrozenAndDrained())
                .isFalse();
        FetchLogResultForBucket result = fetch(bucket, new FetchParams(-1, 1024), 0);
        assertThat(result.isFrozenAndDrained()).isTrue();
        assertThat(result.getHighWatermark()).isEqualTo(end);
    }

    private Long notifyLeader(TableBucket bucket, boolean frozen) {
        return notifyRole(bucket, TABLET_SERVER_ID, INITIAL_LEADER_EPOCH, frozen);
    }

    private Long notifyRole(TableBucket bucket, int leader, int epoch, boolean frozen) {
        PhysicalTablePath path =
                bucket.getTableId() == DATA1_TABLE_ID_PK
                        ? DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024
                        : DATA1_PHYSICAL_TABLE_PATH_PA_2024;
        return notifyRole(path, bucket, leader, epoch, frozen);
    }

    private Long notifyRole(
            PhysicalTablePath path, TableBucket bucket, int leader, int epoch, boolean frozen) {
        return notifyRole(
                path, bucket, leader, epoch, frozen, Collections.singletonList(TABLET_SERVER_ID));
    }

    private Long notifyRole(
            PhysicalTablePath path,
            TableBucket bucket,
            int leader,
            int epoch,
            boolean frozen,
            List<Integer> replicas) {
        NotifyLeaderAndIsrData data =
                new NotifyLeaderAndIsrData(
                        path,
                        bucket,
                        replicas,
                        new LeaderAndIsr(
                                leader,
                                epoch,
                                replicas,
                                Collections.emptyList(),
                                INITIAL_COORDINATOR_EPOCH,
                                epoch),
                        TEST_ROUTING_BUCKET_COUNT,
                        0L,
                        frozen);
        CompletableFuture<List<NotifyLeaderAndIsrResultForBucket>> response =
                new CompletableFuture<>();
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH, Collections.singletonList(data), response::complete);
        NotifyLeaderAndIsrResultForBucket result = response.join().get(0);
        assertThat(result.failed()).isFalse();
        return result.getFrozenLogEndOffset();
    }
}
