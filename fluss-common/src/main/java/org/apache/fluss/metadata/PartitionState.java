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

package org.apache.fluss.metadata;

import org.apache.fluss.annotation.Internal;

/** Lifecycle state of a physical partition. */
@Internal
public enum PartitionState {
    /** The partition is open for writes. */
    ACTIVE,

    /** A freeze request has been persisted. Some bucket leaders may still accept writes. */
    FREEZING,

    /** All bucket leaders have confirmed the write fence. Earlier writes may still commit. */
    FROZEN,

    /** The partition is frozen and all frozen data has been committed to the lake. */
    FULLY_TIERED;

    /** Returns whether all bucket leaders have confirmed the write fence. */
    public boolean isFrozen() {
        return this == FROZEN || this == FULLY_TIERED;
    }
}
