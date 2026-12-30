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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.NotCoordinatorLeaderException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.PartitionState;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.coordinator.event.AccessContextEvent;
import org.apache.fluss.server.coordinator.event.EventManager;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrRequestContext;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrResponseReceivedEvent;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.metadata.SystemTables;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.concurrent.FutureUtils.completedExceptionally;
import static org.apache.fluss.utils.function.FunctionUtils.uncheckedFunction;

/**
 * Freezes writes on bucket leaders and tracks lake progress. A leader or ISR change invalidates
 * that bucket's acknowledgement. After a restart, the coordinator resumes unfinished freezes from
 * ZooKeeper. A later retention scan decides whether a fully tiered partition can be deleted.
 */
@NotThreadSafe
public class PartitionFreezeManager implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(PartitionFreezeManager.class);
    // How often to revisit pending freezes and how long to wait after a failed freeze request.
    private static final long FREEZE_RETRY_INTERVAL_MS = 30_000;
    // Wait this long after a lake offset read request before polling ZooKeeper again.
    private static final long LAKE_OFFSET_POLL_INTERVAL_MS = 600_000;
    // Count freeze requests by bucket across all tablet servers in the batch.
    private static final int MAX_BUCKETS_PER_FREEZE_BATCH = 128;

    private final MetadataManager metadataManager;
    private final ZooKeeperClient zkClient;
    private final EventManager eventManager;
    private final CoordinatorContext context;
    private final Scheduler scheduler;
    private final Clock clock;
    private final Executor ioExecutor;
    private final CoordinatorRequestBatch requestBatch;
    private final Map<Long, TableFreezes> pendingFreezes = new LinkedHashMap<>();
    private ScheduledFuture<?> freezeSchedule;
    private long nextFreezeRequestId;
    private volatile boolean closed;

    /** Creates a coordinator using the existing role request batch and shared scheduler. */
    public PartitionFreezeManager(
            MetadataManager metadataManager,
            ZooKeeperClient zkClient,
            CoordinatorChannelManager channelManager,
            EventManager eventManager,
            CoordinatorContext context,
            Scheduler scheduler,
            Clock clock,
            Executor ioExecutor) {
        this.metadataManager = metadataManager;
        this.zkClient = zkClient;
        this.eventManager = eventManager;
        this.context = context;
        this.scheduler = scheduler;
        this.clock = clock == null ? SystemClock.getInstance() : clock;
        this.ioExecutor = ioExecutor;
        this.requestBatch =
                new CoordinatorRequestBatch(channelManager, eventManager, context, b -> null);
    }

    /** Starts retries for unfinished tasks on the coordinator event thread. */
    public void startup() {
        freezeSchedule =
                scheduler.schedule(
                        "partition-freeze",
                        () -> enqueue(this::processPendingFreezes),
                        0,
                        FREEZE_RETRY_INTERVAL_MS);
    }

    /** Records a user freeze on the coordinator event thread without scheduling a drop. */
    void freezePartition(long tableId, long partitionId) {
        if (closed) {
            throw new NotCoordinatorLeaderException("Coordinator is no longer active.");
        }
        TableInfo table = context.getTableInfoById(tableId);
        PhysicalTablePath path = context.getPhysicalTablePath(partitionId).orElse(null);
        TablePartition partition = new TablePartition(tableId, partitionId);
        if (table == null
                || path == null
                || !table.getTablePath().equals(path.getTablePath())
                || context.isTableQueuedForDeletion(tableId)
                || context.isPartitionQueuedForDeletion(partition)) {
            throw unknownPartition(partition);
        }
        if (!table.isPartitioned()
                || table.isIndexTable()
                || SystemTables.isSystemTable(path.getTablePath())
                || HISTORICAL_PARTITION_VALUE.equals(path.getPartitionName())) {
            throw new InvalidPartitionException("Only regular partitions support freezing.");
        }
        Optional<PartitionRegistration> stored;
        try {
            stored = persistFreeze(path, partition);
        } catch (RuntimeException failure) {
            // A manual request has no periodic discovery pass to pick up a lost ZooKeeper reply.
            stored =
                    metadataManager
                            .getOptionalPartitionRegistration(
                                    path.getTablePath(), path.getPartitionName())
                            .filter(reg -> reg.toTablePartition().equals(partition))
                            .filter(PartitionRegistration::isFreezeRequested);
            if (!stored.isPresent()) {
                throw failure;
            }
        }
        // Check the durable identity first. The context may still contain a dropped partition.
        PartitionRegistration registration = stored.orElseThrow(() -> unknownPartition(partition));
        if (!context.isPartitionFrozen(partitionId)) {
            startFreeze(path, registration);
        }
    }

    private static PartitionNotExistException unknownPartition(TablePartition partition) {
        return new PartitionNotExistException("Unknown partition " + partition);
    }

    /** Freezes an expired partition, or deletes it if this scan finds it fully tiered. */
    public void requestDrop(TablePath tablePath, long tableId, String partitionName) {
        PhysicalTablePath path = PhysicalTablePath.of(tablePath, partitionName);
        enqueue(() -> handleExpiredPartition(path, tableId));
    }

    CompletableFuture<Void> requestFreeze(long tableId, long partitionId) {
        return enqueue(() -> freezePartition(tableId, partitionId));
    }

    private CompletableFuture<Void> enqueue(Runnable action) {
        if (closed) {
            return completedExceptionally(
                    new NotCoordinatorLeaderException("Coordinator is no longer active."));
        }
        AccessContextEvent<Void> event =
                new AccessContextEvent<>(
                        ignored -> {
                            action.run();
                            return null;
                        });
        eventManager.put(event);
        return event.getResultFuture();
    }

    private void handleExpiredPartition(PhysicalTablePath path, long tableId) {
        if (closed || HISTORICAL_PARTITION_VALUE.equals(path.getPartitionName())) {
            return;
        }
        Long partitionId = context.getPartitionId(path).orElse(null);
        if (partitionId == null) {
            return;
        }
        TablePartition partition = new TablePartition(tableId, partitionId);
        TableFreezes table = pendingFreezes.get(tableId);
        if (table != null && table.partitions.containsKey(partition)) {
            return;
        }
        try {
            Optional<PartitionRegistration> stored = persistFreeze(path, partition);
            if (!stored.isPresent()) {
                // Retention may have raced with partition removal or replacement.
                return;
            }
            if (stored.get().isFullyTiered()) {
                TableInfo tableInfo = context.getTableInfoById(tableId);
                if (tableInfo != null) {
                    metadataManager.dropFrozenPartition(
                            tableInfo, path.getPartitionName(), partitionId);
                }
            } else {
                startFreeze(path, stored.get());
            }
        } catch (Exception e) {
            LOG.warn("Failed to process expired partition {}.", path, e);
        }
    }

    private Optional<PartitionRegistration> persistFreeze(
            PhysicalTablePath path, TablePartition partition) {
        return metadataManager.advancePartitionState(
                path.getTablePath(), path.getPartitionName(), partition, PartitionState.FREEZING);
    }

    private void startFreeze(PhysicalTablePath path, PartitionRegistration registration) {
        if (registerFrozenPartition(path, registration)) {
            processFrozenPartitions(Collections.singletonList(registration.toTablePartition()));
        }
    }

    /** Retries unfinished work and sends bounded batches independently of retention discovery. */
    void processPendingFreezes() {
        if (closed) {
            return;
        }
        List<TablePartition> partitions = new ArrayList<>();
        for (TableFreezes table : pendingFreezes.values()) {
            partitions.addAll(table.partitions.keySet());
        }
        processFrozenPartitions(partitions);
    }

    private void processFrozenPartitions(List<TablePartition> partitions) {
        if (partitions.isEmpty()) {
            return;
        }
        Set<Integer> liveServers = context.liveTabletServerSet();
        liveServers.removeIf(serverId -> serverId < 0);
        long now = clock.milliseconds();
        // Count buckets toward the batch limit because one RPC can carry several buckets.
        int queuedBuckets = 0;
        // Both callers pass registered partitions on the coordinator event thread.
        for (TablePartition partition : partitions) {
            long tableId = partition.getTableId();
            TableFreezes table = pendingFreezes.get(tableId);
            if (!context.containsPartitionId(partition.getPartitionId())
                    || context.isPartitionQueuedForDeletion(partition)) {
                // An explicit drop can start while retention is waiting for lake tiering.
                removeFreeze(partition, table);
                continue;
            }
            // Updating a LinkedHashMap entry keeps its position. Reinsert at the end so other
            // tables and partitions get a turn when the batch fills up.
            PendingFreeze freeze = table.partitions.remove(partition);
            table.partitions.put(partition, freeze);
            pendingFreezes.remove(tableId);
            pendingFreezes.put(tableId, table);
            try {
                if (tryCompleteFreeze(partition, table, freeze)) {
                    continue;
                }
                for (Integer bucketId : context.getPartitionAssignment(partition).keySet()) {
                    TableBucket bucket =
                            new TableBucket(
                                    partition.getTableId(), partition.getPartitionId(), bucketId);
                    LeaderAndIsr leaderAndIsr = context.getBucketLeaderAndIsr(bucket).orElse(null);
                    if (leaderAndIsr == null || !liveServers.contains(leaderAndIsr.leader())) {
                        freeze.freezeAttempts.remove(bucketId);
                        continue;
                    }
                    FreezeAttempt attempt = freeze.freezeAttempts.get(bucketId);
                    // A leader or epoch change needs a new freeze request. Otherwise, wait for the
                    // in-flight request or its retry deadline, and keep any acknowledged freeze.
                    if (attempt != null && attempt.shouldSkipFreezeRequest(leaderAndIsr, now)) {
                        // Recheck durable lake progress even if no tiering notification arrives.
                        if (isLakeEnabled(tableId)
                                && attempt.frozenLogEndOffset != null
                                && now >= table.nextLakeOffsetPollAt
                                && table.lakeOffsetsRead.isDone()
                                && !attempt.isCoveredBy(table.getLakeOffset(bucket))) {
                            requestLakeOffsets(tableId, table);
                        }
                        continue;
                    }
                    // Validate the batch only when there is a bucket to add.
                    if (queuedBuckets == 0) {
                        requestBatch.newBatch();
                    }
                    long requestId = ++nextFreezeRequestId;
                    requestBatch.addPartitionFreezeRequest(
                            freeze.path, bucket, leaderAndIsr, requestId);
                    freeze.freezeAttempts.put(bucketId, new FreezeAttempt(leaderAndIsr, requestId));
                    // Keep the batch bounded and leave the remaining buckets for the next pass.
                    if (++queuedBuckets == MAX_BUCKETS_PER_FREEZE_BATCH) {
                        break;
                    }
                }
            } catch (Exception e) {
                LOG.warn("Failed to process frozen partition {}.", freeze.path, e);
            }
            if (queuedBuckets == MAX_BUCKETS_PER_FREEZE_BATCH) {
                break;
            }
        }
        if (queuedBuckets > 0) {
            requestBatch.sendRequestToTabletServers(context.getCoordinatorEpoch());
        }
    }

    /** Matches each reply to its pending freeze request. */
    void onResponse(NotifyLeaderAndIsrResponseReceivedEvent event) {
        if (closed || pendingFreezes.isEmpty()) {
            return;
        }
        Map<TableBucket, NotifyLeaderAndIsrResultForBucket> results = new HashMap<>();
        event.getNotifyLeaderAndIsrResultForBuckets()
                .forEach(r -> results.put(r.getTableBucket(), r));
        for (Map.Entry<TableBucket, NotifyLeaderAndIsrRequestContext> entry :
                event.getRequestContexts().entrySet()) {
            TableBucket bucket = entry.getKey();
            Long partitionId = bucket.getPartitionId();
            Long freezeRequestId = entry.getValue().getPartitionFreezeRequestId();
            if (partitionId == null || freezeRequestId == null) {
                continue;
            }
            TablePartition partition = new TablePartition(bucket.getTableId(), partitionId);
            TableFreezes table = pendingFreezes.get(bucket.getTableId());
            PendingFreeze freeze = table == null ? null : table.partitions.get(partition);
            if (freeze == null) {
                continue;
            }
            FreezeAttempt attempt = freeze.freezeAttempts.get(bucket.getBucket());
            if (attempt == null || !freezeRequestId.equals(attempt.pendingRequestId)) {
                continue;
            }
            NotifyLeaderAndIsrResultForBucket result = results.get(bucket);
            Long offset = result == null || result.failed() ? null : result.getFrozenLogEndOffset();
            attempt.onResponse(offset, clock.milliseconds());
            if (attempt.frozenLogEndOffset == null) {
                continue;
            }
            tryCompleteFreeze(partition, table, freeze);
        }
    }

    /** Refreshes the durable lake progress of tables with frozen partitions awaiting tiering. */
    void onLakeSnapshotCommit(Set<Long> tableIds) {
        if (closed) {
            return;
        }
        for (long tableId : tableIds) {
            TableFreezes table = pendingFreezes.get(tableId);
            if (table != null && !table.partitions.isEmpty() && isLakeEnabled(tableId)) {
                requestLakeOffsets(tableId, table);
            }
        }
    }

    private void requestLakeOffsets(long tableId, TableFreezes table) {
        table.nextLakeOffsetPollAt = clock.milliseconds() + LAKE_OFFSET_POLL_INTERVAL_MS;
        // Apply reads in order so an older snapshot cannot replace newer offsets.
        table.lakeOffsetsRead =
                table.lakeOffsetsRead
                        .thenApplyAsync(
                                uncheckedFunction(ignored -> readLakeOffsets(tableId)), ioExecutor)
                        .handle(
                                (offsets, failure) -> {
                                    if (failure == null) {
                                        enqueue(
                                                () ->
                                                        handleLakeOffsetsReadResult(
                                                                tableId, table, offsets));
                                    } else {
                                        LOG.warn(
                                                "Failed to read committed lake progress for table {}.",
                                                tableId,
                                                failure);
                                    }
                                    return offsets;
                                });
    }

    private Map<TableBucket, Long> readLakeOffsets(long tableId) throws Exception {
        return zkClient.getLakeTableSnapshot(tableId, null)
                .map(LakeTableSnapshot::getBucketLogEndOffset)
                .orElseGet(Collections::emptyMap);
    }

    private void handleLakeOffsetsReadResult(
            long tableId, TableFreezes table, Map<TableBucket, Long> offsets) {
        if (closed || pendingFreezes.get(tableId) != table) {
            return;
        }
        table.lakeOffsets = offsets;
        for (TablePartition partition : new ArrayList<>(table.partitions.keySet())) {
            tryCompleteFreeze(partition, table, table.partitions.get(partition));
        }
    }

    private boolean tryCompleteFreeze(
            TablePartition partition, TableFreezes table, PendingFreeze freeze) {
        Set<Integer> buckets = context.getPartitionAssignment(partition).keySet();
        Integer expected = context.getPartitionBucketCount(partition);
        if (buckets.isEmpty() || expected == null || buckets.size() != expected) {
            return false;
        }
        long tableId = partition.getTableId();
        boolean lakeEnabled = isLakeEnabled(tableId);
        for (Integer bucketId : buckets) {
            TableBucket bucket = new TableBucket(tableId, partition.getPartitionId(), bucketId);
            FreezeAttempt attempt = freeze.freezeAttempts.get(bucketId);
            LeaderAndIsr leaderAndIsr = context.getBucketLeaderAndIsr(bucket).orElse(null);
            if (attempt == null || !attempt.isAcknowledgedBy(leaderAndIsr)) {
                return false;
            }
        }
        try {
            if (freeze.state == PartitionState.FREEZING) {
                Optional<PartitionRegistration> stored =
                        metadataManager.advancePartitionState(
                                freeze.path.getTablePath(),
                                freeze.path.getPartitionName(),
                                partition,
                                PartitionState.FROZEN);
                if (!stored.isPresent()) {
                    removeFreeze(partition, table);
                    return true;
                }
                freeze.state = stored.get().getPartitionState();
                if (!lakeEnabled) {
                    removeFreeze(partition, table);
                    return true;
                }
                if (table.needsLakeOffsets()
                        && freeze.freezeAttempts.values().stream()
                                .anyMatch(
                                        a ->
                                                a.frozenLogEndOffset != null
                                                        && a.frozenLogEndOffset > 0)) {
                    requestLakeOffsets(tableId, table);
                }
            }
            if (!lakeEnabled) {
                removeFreeze(partition, table);
                return true;
            }
            for (Integer bucketId : buckets) {
                TableBucket bucket = new TableBucket(tableId, partition.getPartitionId(), bucketId);
                FreezeAttempt attempt = freeze.freezeAttempts.get(bucketId);
                if (!attempt.isCoveredBy(table.getLakeOffset(bucket))) {
                    return false;
                }
            }
            metadataManager.advancePartitionState(
                    freeze.path.getTablePath(),
                    freeze.path.getPartitionName(),
                    partition,
                    PartitionState.FULLY_TIERED);
            removeFreeze(partition, table);
            return true;
        } catch (Exception e) {
            LOG.warn("Failed to complete freeze or tiering for partition {}.", freeze.path, e);
        }
        return false;
    }

    private boolean isLakeEnabled(long tableId) {
        TableInfo tableInfo = context.getTableInfoById(tableId);
        return tableInfo != null && tableInfo.getTableConfig().isDataLakeEnabled();
    }

    private void removeFreeze(TablePartition partition, TableFreezes table) {
        table.partitions.remove(partition);
        if (table.partitions.isEmpty()) {
            pendingFreezes.remove(partition.getTableId());
        }
    }

    /** Restores the write fence and returns whether any work remains for this partition. */
    boolean registerFrozenPartition(PhysicalTablePath path, PartitionRegistration partition) {
        if (!HISTORICAL_PARTITION_VALUE.equals(path.getPartitionName())) {
            context.markPartitionFrozen(partition.getPartitionId());
            PartitionState state = partition.getPartitionState();
            if (state == PartitionState.FULLY_TIERED
                    || (state == PartitionState.FROZEN && !isLakeEnabled(partition.getTableId()))) {
                return false;
            }
            PendingFreeze freeze =
                    pendingFreezes
                            .computeIfAbsent(partition.getTableId(), ignored -> new TableFreezes())
                            .partitions
                            .computeIfAbsent(
                                    partition.toTablePartition(),
                                    ignored -> new PendingFreeze(path, state));
            freeze.state = state;
            return true;
        }
        return false;
    }

    @Override
    public void close() {
        closed = true;
        if (freezeSchedule != null) {
            freezeSchedule.cancel(false);
        }
    }

    private static final class TableFreezes {
        private final Map<TablePartition, PendingFreeze> partitions = new LinkedHashMap<>();
        // An empty map is a successful read with no committed offsets.
        private @Nullable Map<TableBucket, Long> lakeOffsets;
        private CompletableFuture<Map<TableBucket, Long>> lakeOffsetsRead = completedFuture(null);
        // Earliest polling time in milliseconds. Commit notifications can request a read sooner.
        private long nextLakeOffsetPollAt;

        private @Nullable Long getLakeOffset(TableBucket bucket) {
            return lakeOffsets == null ? null : lakeOffsets.get(bucket);
        }

        private boolean needsLakeOffsets() {
            return lakeOffsets == null
                    && lakeOffsetsRead.isDone()
                    && lakeOffsetsRead.getNow(null) == null;
        }
    }

    private static final class PendingFreeze {
        private final PhysicalTablePath path;
        private PartitionState state;
        // The latest attempt per bucket ID, used to match freeze replies and check lake coverage.
        private final Map<Integer, FreezeAttempt> freezeAttempts = new HashMap<>();

        private PendingFreeze(PhysicalTablePath path, PartitionState state) {
            this.path = path;
            this.state = state;
        }
    }

    private static final class FreezeAttempt {
        // A freeze acknowledgement is valid only for this leader and ISR state.
        private final LeaderAndIsr leaderAndIsr;
        // Set while awaiting a reply and used to ignore replies from earlier attempts.
        private @Nullable Long pendingRequestId;
        // The log end offset after freezing, or null until the leader confirms the freeze.
        private @Nullable Long frozenLogEndOffset;
        // Earliest retry time in milliseconds after failure for the same leader and ISR state.
        private long retryAt;

        private FreezeAttempt(LeaderAndIsr leaderAndIsr, long requestId) {
            this.leaderAndIsr = leaderAndIsr;
            this.pendingRequestId = requestId;
        }

        private void onResponse(@Nullable Long offset, long now) {
            pendingRequestId = null;
            if (offset == null || offset < 0) {
                retryAt = now + FREEZE_RETRY_INTERVAL_MS;
            } else {
                frozenLogEndOffset = offset;
            }
        }

        private boolean shouldSkipFreezeRequest(LeaderAndIsr currentLeaderAndIsr, long now) {
            return leaderAndIsr.equals(currentLeaderAndIsr)
                    && (pendingRequestId != null || frozenLogEndOffset != null || now < retryAt);
        }

        private boolean isAcknowledgedBy(@Nullable LeaderAndIsr current) {
            return frozenLogEndOffset != null && leaderAndIsr.equals(current);
        }

        private boolean isCoveredBy(@Nullable Long lakeOffset) {
            return frozenLogEndOffset != null
                    && (frozenLogEndOffset == 0
                            || (lakeOffset != null && frozenLogEndOffset <= lakeOffset));
        }
    }
}
