/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.kubernetes.operator.sharding;

/** In-flight reconciliation admission and ownership-generation fence. */
public interface ReconciliationGuard extends AutoCloseable {

    ReconciliationGuard ALLOW =
            new ReconciliationGuard() {
                @Override
                public boolean isAcquired() {
                    return true;
                }

                @Override
                public boolean isValid() {
                    return true;
                }

                @Override
                public void close() {}
            };

    ReconciliationGuard REJECTED =
            new ReconciliationGuard() {
                @Override
                public boolean isAcquired() {
                    return false;
                }

                @Override
                public boolean isValid() {
                    return false;
                }

                @Override
                public void close() {}
            };

    boolean isAcquired();

    boolean isValid();

    default void validate() {
        if (!isValid()) {
            throw new StaleShardOwnershipException(
                    "Reconciliation no longer holds its shard ownership generation.");
        }
    }

    @Override
    void close();
}
