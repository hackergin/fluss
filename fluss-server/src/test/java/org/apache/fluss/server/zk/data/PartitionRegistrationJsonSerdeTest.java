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

package org.apache.fluss.server.zk.data;

import org.apache.fluss.metadata.PartitionState;
import org.apache.fluss.utils.json.JsonSerdeTestBase;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link PartitionRegistrationJsonSerde}. */
class PartitionRegistrationJsonSerdeTest extends JsonSerdeTestBase<PartitionRegistration> {

    PartitionRegistrationJsonSerdeTest() {
        super(PartitionRegistrationJsonSerde.INSTANCE);
    }

    @Override
    protected PartitionRegistration[] createObjects() {
        PartitionRegistration[] partitionRegistrations = new PartitionRegistration[6];

        partitionRegistrations[0] =
                new PartitionRegistration(1234L, 5678L, "file://local/remote", null);
        partitionRegistrations[1] = new PartitionRegistration(246L, 135L, null, null);
        // a partition with a per-partition bucket count
        partitionRegistrations[2] =
                new PartitionRegistration(1234L, 5678L, "file://local/remote", 8);
        partitionRegistrations[3] = partitionRegistrations[2].advanceTo(PartitionState.FREEZING);
        partitionRegistrations[4] = partitionRegistrations[3].advanceTo(PartitionState.FROZEN);
        partitionRegistrations[5] =
                partitionRegistrations[4].advanceTo(PartitionState.FULLY_TIERED);

        return partitionRegistrations;
    }

    @Override
    protected String[] expectedJsons() {
        return new String[] {
            "{\"version\":2,\"table_id\":1234,\"partition_id\":5678,\"remote_data_dir\":\"file://local/remote\"}",
            "{\"version\":2,\"table_id\":246,\"partition_id\":135}",
            "{\"version\":2,\"table_id\":1234,\"partition_id\":5678,\"remote_data_dir\":\"file://local/remote\",\"bucket_count\":8}",
            "{\"version\":2,\"table_id\":1234,\"partition_id\":5678,\"remote_data_dir\":\"file://local/remote\",\"bucket_count\":8,\"partition_state\":\"FREEZING\"}",
            "{\"version\":2,\"table_id\":1234,\"partition_id\":5678,\"remote_data_dir\":\"file://local/remote\",\"bucket_count\":8,\"partition_state\":\"FROZEN\"}",
            "{\"version\":2,\"table_id\":1234,\"partition_id\":5678,\"remote_data_dir\":\"file://local/remote\",\"bucket_count\":8,\"partition_state\":\"FULLY_TIERED\"}"
        };
    }

    @Test
    void testLegacyFreezeIntent() throws IOException {
        String json = "{\"version\":2,\"table_id\":1234,\"partition_id\":5678,\"frozen\":true}";
        PartitionRegistration registration =
                JsonSerdeUtils.readValue(
                        json.getBytes(StandardCharsets.UTF_8),
                        PartitionRegistrationJsonSerde.INSTANCE);

        assertThat(registration.isFreezeRequested()).isTrue();
        assertThat(registration.getPartitionState()).isEqualTo(PartitionState.FREEZING);
    }

    @Test
    void testUnknownStateCannotReopenPartition() {
        String json = "{\"table_id\":1,\"partition_id\":2,\"partition_state\":\"UNKNOWN\"}";
        assertThatThrownBy(
                        () ->
                                JsonSerdeUtils.readValue(
                                        json.getBytes(StandardCharsets.UTF_8),
                                        PartitionRegistrationJsonSerde.INSTANCE))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testFreezeAndDropAreMonotonic() {
        PartitionRegistration active = new PartitionRegistration(1234L, 5678L, null, null);
        PartitionRegistration freezing = active.advanceTo(PartitionState.FREEZING);
        PartitionRegistration frozen = freezing.advanceTo(PartitionState.FROZEN);
        assertThat(active.advanceTo(PartitionState.FROZEN)).isEqualTo(active);
        assertThat(freezing.isFreezeRequested()).isTrue();
        assertThat(frozen.getPartitionState()).isEqualTo(PartitionState.FROZEN);
        assertThat(frozen.advanceTo(PartitionState.FREEZING)).isEqualTo(frozen);

        PartitionRegistration tiered = frozen.advanceTo(PartitionState.FULLY_TIERED);
        assertThat(active.advanceTo(PartitionState.FULLY_TIERED)).isEqualTo(active);
        assertThat(freezing.advanceTo(PartitionState.FULLY_TIERED)).isEqualTo(freezing);
        assertThat(tiered.isFullyTiered()).isTrue();
        assertThat(tiered.isFrozen()).isTrue();
        assertThat(tiered.advanceTo(PartitionState.FROZEN)).isEqualTo(tiered);
        assertThat(tiered.advanceTo(PartitionState.FREEZING)).isEqualTo(tiered);
    }

    @Test
    void testMetadataBackfillsPreserveState() {
        PartitionRegistration old = new PartitionRegistration(1234L, 5678L, null, null);
        PartitionRegistration updated = new PartitionRegistration(1234L, 5678L, "/dir", 8);
        assertThat(
                        old.advanceTo(PartitionState.FREEZING)
                                .newRemoteDataDir("/dir")
                                .withBucketCount(8))
                .isEqualTo(updated.advanceTo(PartitionState.FREEZING));
        assertThat(
                        old.advanceTo(PartitionState.FREEZING)
                                .advanceTo(PartitionState.FROZEN)
                                .advanceTo(PartitionState.FULLY_TIERED)
                                .newRemoteDataDir("/dir")
                                .withBucketCount(8))
                .isEqualTo(
                        updated.advanceTo(PartitionState.FREEZING)
                                .advanceTo(PartitionState.FROZEN)
                                .advanceTo(PartitionState.FULLY_TIERED));
    }

    @Test
    void testTablePartitionCompatibility() throws IOException {
        // Test that old TablePartition format (without remote_data_dir) can be deserialized
        // correctly as PartitionRegistration
        String tablePartitionJson = "{\"version\":1,\"table_id\":1234,\"partition_id\":5678}";
        PartitionRegistration actual =
                JsonSerdeUtils.readValue(
                        tablePartitionJson.getBytes(StandardCharsets.UTF_8),
                        PartitionRegistrationJsonSerde.INSTANCE);

        PartitionRegistration expected = new PartitionRegistration(1234L, 5678L, null, null);
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void testBucketCountBackwardCompatibility() throws IOException {
        // A v1 registration (written before per-partition bucket count existed) has no
        // bucket_count field. It must deserialize with a null bucketCount so that
        // callers fall back to the table-level bucket count.
        String v1Json =
                "{\"version\":1,\"table_id\":1234,\"partition_id\":5678,\"remote_data_dir\":\"file://local/remote\"}";
        PartitionRegistration actual =
                JsonSerdeUtils.readValue(
                        v1Json.getBytes(StandardCharsets.UTF_8),
                        PartitionRegistrationJsonSerde.INSTANCE);

        assertThat(actual.getBucketCount()).isNull();
        assertThat(actual)
                .isEqualTo(new PartitionRegistration(1234L, 5678L, "file://local/remote", null));
    }
}
