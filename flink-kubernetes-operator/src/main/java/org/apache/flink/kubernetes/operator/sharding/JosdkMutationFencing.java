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

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.DeleteControl;

import java.util.ArrayList;

/** Completes JOSDK-owned mutations while the reconciliation guard is still active. */
public final class JosdkMutationFencing {

    private JosdkMutationFencing() {}

    public static <R extends HasMetadata> DeleteControl completeFinalizerRemoval(
            ResourceOwnership ownership,
            R resource,
            Context<R> context,
            KubernetesClient reconciliationClient,
            DeleteControl deleteControl) {
        if (ownership == ResourceOwnership.ALLOW_ALL || !deleteControl.isRemoveFinalizer()) {
            return deleteControl;
        }

        String finalizer = context.getControllerConfiguration().getFinalizerName();
        var finalizers = resource.getMetadata().getFinalizers();
        if (finalizers != null && finalizers.contains(finalizer)) {
            var updatedFinalizers = new ArrayList<>(finalizers);
            updatedFinalizers.remove(finalizer);
            resource.getMetadata().setFinalizers(updatedFinalizers);
            reconciliationClient.resource(resource).lockResourceVersion().update();
        }
        return DeleteControl.noFinalizerRemoval();
    }
}
