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

package org.apache.fluss.rpc.protocol;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.PbFetchLogRespForBucket;
import org.apache.fluss.rpc.util.CommonRpcMessageUtils;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies the prototype's wire-level distinction between an empty poll and a frozen end. */
class PartitionFreezeProtocolTest {

    private static final TableBucket BUCKET = new TableBucket(1L, 2L, 0);
    private static final TablePath TABLE = TablePath.of("freeze", "protocol");

    @Test
    void testDrainedEmptyBucketUsesZeroHighWatermark() {
        PbFetchLogRespForBucket response = emptyResponse().setFrozenAndDrained(true);
        FetchLogResultForBucket decoded =
                CommonRpcMessageUtils.getFetchLogResultForBucket(BUCKET, TABLE, response);

        assertThat(decoded.succeeded()).isTrue();
        assertThat(decoded.isFrozenAndDrained()).isTrue();
        assertThat(decoded.getHighWatermark()).isZero();
    }

    @Test
    void testLegacyEmptyPollDoesNotImplyCompletion() {
        FetchLogResultForBucket decoded =
                CommonRpcMessageUtils.getFetchLogResultForBucket(BUCKET, TABLE, emptyResponse());

        assertThat(decoded.isFrozenAndDrained()).isFalse();
    }

    @Test
    void testDrainedFetchUsesItsOwnHighWatermarkWithoutRecords() {
        PbFetchLogRespForBucket response =
                new PbFetchLogRespForBucket()
                        .setBucketId(0)
                        .setHighWatermark(42L)
                        .setLogStartOffset(0L)
                        .setFrozenAndDrained(true);
        FetchLogResultForBucket decoded =
                CommonRpcMessageUtils.getFetchLogResultForBucket(BUCKET, TABLE, response);

        assertThat(decoded.isFrozenAndDrained()).isTrue();
        assertThat(decoded.getHighWatermark()).isEqualTo(42L);
        assertThat(decoded.recordsOrEmpty().sizeInBytes()).isZero();
    }

    @Test
    void testMissingLogStartOffsetCannotFinishAnEmptyBucket() {
        PbFetchLogRespForBucket response =
                new PbFetchLogRespForBucket()
                        .setBucketId(0)
                        .setHighWatermark(0L)
                        .setRecords(new byte[0])
                        .setFrozenAndDrained(true);
        FetchLogResultForBucket decoded =
                CommonRpcMessageUtils.getFetchLogResultForBucket(BUCKET, TABLE, response);

        assertThat(decoded.isFrozenAndDrained()).isFalse();
    }

    @Test
    void testExplicitFalseDoesNotFinishAtHighWatermark() {
        FetchLogResultForBucket decoded =
                CommonRpcMessageUtils.getFetchLogResultForBucket(
                        BUCKET, TABLE, emptyResponse().setFrozenAndDrained(false));

        assertThat(decoded.isFrozenAndDrained()).isFalse();
    }

    @Test
    void testMissingHighWatermarkCannotFinishAnEmptyBucket() {
        PbFetchLogRespForBucket response =
                new PbFetchLogRespForBucket().setBucketId(0).setFrozenAndDrained(true);
        FetchLogResultForBucket decoded =
                CommonRpcMessageUtils.getFetchLogResultForBucket(BUCKET, TABLE, response);

        assertThat(decoded.isFrozenAndDrained()).isFalse();
        assertThat(decoded.getHighWatermark()).isNegative();
    }

    @Test
    void testNegativeHighWatermarkCannotFinishABucket() {
        PbFetchLogRespForBucket response =
                emptyResponse().setHighWatermark(-1L).setFrozenAndDrained(true);
        FetchLogResultForBucket decoded =
                CommonRpcMessageUtils.getFetchLogResultForBucket(BUCKET, TABLE, response);

        assertThat(decoded.isFrozenAndDrained()).isFalse();
    }

    @Test
    void testDataGapErrorTakesPrecedenceOverCompletion() {
        PbFetchLogRespForBucket response =
                emptyResponse()
                        .setFrozenAndDrained(true)
                        .setErrorCode(Errors.LOG_OFFSET_OUT_OF_RANGE_EXCEPTION.code());
        FetchLogResultForBucket decoded =
                CommonRpcMessageUtils.getFetchLogResultForBucket(BUCKET, TABLE, response);

        assertThat(decoded.failed()).isTrue();
        assertThat(decoded.getErrorCode())
                .isEqualTo(Errors.LOG_OFFSET_OUT_OF_RANGE_EXCEPTION.code());
        assertThat(decoded.isFrozenAndDrained()).isFalse();
    }

    private static PbFetchLogRespForBucket emptyResponse() {
        return new PbFetchLogRespForBucket()
                .setBucketId(0)
                .setHighWatermark(0L)
                .setLogStartOffset(0L)
                .setRecords(new byte[0]);
    }
}
