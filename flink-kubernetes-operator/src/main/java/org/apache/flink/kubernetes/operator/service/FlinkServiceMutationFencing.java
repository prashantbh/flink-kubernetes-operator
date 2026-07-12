/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.kubernetes.operator.service;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.spec.FlinkSessionJobSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobSpec;
import org.apache.flink.kubernetes.operator.api.status.FlinkDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.Savepoint;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.observer.CheckpointFetchResult;
import org.apache.flink.kubernetes.operator.observer.CheckpointStatsResult;
import org.apache.flink.kubernetes.operator.observer.SavepointFetchResult;
import org.apache.flink.kubernetes.operator.sharding.ReconciliationMutationGuard;
import org.apache.flink.runtime.client.JobStatusMessage;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.rest.messages.JobExceptionsInfoWithHistory;

import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.client.KubernetesClient;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;

/** Adds assignment-generation validation to mutating Flink service calls. */
public final class FlinkServiceMutationFencing implements FlinkService {

    private final FlinkService delegate;

    private FlinkServiceMutationFencing(FlinkService delegate) {
        this.delegate = delegate;
    }

    public static FlinkService wrap(FlinkService delegate) {
        return new FlinkServiceMutationFencing(delegate);
    }

    @Override
    public KubernetesClient getKubernetesClient() {
        return delegate.getKubernetesClient();
    }

    @Override
    public void submitApplicationCluster(
            JobSpec jobSpec, Configuration conf, boolean requireHaMetadata) throws Exception {
        runCheckedMutation(
                () -> delegate.submitApplicationCluster(jobSpec, conf, requireHaMetadata));
    }

    @Override
    public boolean isHaMetadataAvailable(Configuration conf) {
        return delegate.isHaMetadataAvailable(conf);
    }

    @Override
    public boolean atLeastOneCheckpoint(Configuration conf) {
        return delegate.atLeastOneCheckpoint(conf);
    }

    @Override
    public void submitSessionCluster(Configuration conf) throws Exception {
        runCheckedMutation(() -> delegate.submitSessionCluster(conf));
    }

    @Override
    public JobID submitJobToSessionCluster(
            ObjectMeta meta,
            FlinkSessionJobSpec spec,
            JobID jobID,
            Configuration conf,
            @Nullable String savepoint)
            throws Exception {
        return callCheckedMutation(
                () -> delegate.submitJobToSessionCluster(meta, spec, jobID, conf, savepoint));
    }

    @Override
    public boolean isJobManagerPortReady(Configuration config) {
        return delegate.isJobManagerPortReady(config);
    }

    @Override
    public Optional<JobStatusMessage> getJobStatus(Configuration conf, JobID jobId)
            throws Exception {
        return delegate.getJobStatus(conf, jobId);
    }

    @Override
    public JobResult requestJobResult(Configuration conf, JobID jobID) throws Exception {
        return delegate.requestJobResult(conf, jobID);
    }

    @Override
    public CancelResult cancelJob(
            FlinkDeployment deployment, SuspendMode suspendMode, Configuration conf)
            throws Exception {
        return callCheckedMutation(() -> delegate.cancelJob(deployment, suspendMode, conf));
    }

    @Override
    public void deleteClusterDeployment(
            ObjectMeta meta,
            FlinkDeploymentStatus status,
            Configuration conf,
            boolean deleteHaData) {
        runMutation(() -> delegate.deleteClusterDeployment(meta, status, conf, deleteHaData));
    }

    @Override
    public CancelResult cancelSessionJob(
            FlinkSessionJob sessionJob, SuspendMode suspendMode, Configuration conf)
            throws Exception {
        return callCheckedMutation(() -> delegate.cancelSessionJob(sessionJob, suspendMode, conf));
    }

    @Override
    public String triggerSavepoint(
            String jobId,
            org.apache.flink.core.execution.SavepointFormatType savepointFormatType,
            String savepointDirectory,
            Configuration conf)
            throws Exception {
        return callCheckedMutation(
                () ->
                        delegate.triggerSavepoint(
                                jobId, savepointFormatType, savepointDirectory, conf));
    }

    @Override
    public String triggerCheckpoint(
            String jobId,
            org.apache.flink.core.execution.CheckpointType checkpointType,
            Configuration conf)
            throws Exception {
        return callCheckedMutation(() -> delegate.triggerCheckpoint(jobId, checkpointType, conf));
    }

    @Override
    public Optional<Savepoint> getLastCheckpoint(JobID jobId, Configuration conf) {
        return delegate.getLastCheckpoint(jobId, conf);
    }

    @Override
    public SavepointFetchResult fetchSavepointInfo(
            String triggerId, String jobId, Configuration conf) {
        return delegate.fetchSavepointInfo(triggerId, jobId, conf);
    }

    @Override
    public CheckpointFetchResult fetchCheckpointInfo(
            String triggerId, String jobId, Configuration conf) {
        return delegate.fetchCheckpointInfo(triggerId, jobId, conf);
    }

    @Override
    public CheckpointStatsResult fetchCheckpointStats(
            String jobId, Long checkpointId, Configuration conf) {
        return delegate.fetchCheckpointStats(jobId, checkpointId, conf);
    }

    @Override
    public Tuple2<
                    Optional<CheckpointHistoryWrapper.CompletedCheckpointInfo>,
                    Optional<CheckpointHistoryWrapper.PendingCheckpointInfo>>
            getCheckpointInfo(JobID jobId, Configuration conf) throws Exception {
        return delegate.getCheckpointInfo(jobId, conf);
    }

    @Override
    public void disposeSavepoint(String savepointPath, Configuration conf) throws Exception {
        runCheckedMutation(() -> delegate.disposeSavepoint(savepointPath, conf));
    }

    @Override
    public Map<String, String> getClusterInfo(Configuration conf, @Nullable String jobId)
            throws Exception {
        return delegate.getClusterInfo(conf, jobId);
    }

    @Override
    public PodList getJmPodList(FlinkDeployment deployment, Configuration conf) {
        return delegate.getJmPodList(deployment, conf);
    }

    @Override
    public boolean scale(FlinkResourceContext<?> resourceContext, Configuration deployConfig)
            throws Exception {
        return callCheckedMutation(() -> delegate.scale(resourceContext, deployConfig));
    }

    @Override
    public Map<String, String> getMetrics(
            Configuration conf, String jobId, List<String> metricNames) throws Exception {
        return delegate.getMetrics(conf, jobId, metricNames);
    }

    @Override
    public RestClusterClient<String> getClusterClient(Configuration conf) throws Exception {
        return delegate.getClusterClient(conf);
    }

    @Override
    public JobExceptionsInfoWithHistory getJobExceptions(
            AbstractFlinkResource resource, JobID jobId, Configuration observeConfig)
            throws Exception {
        return delegate.getJobExceptions(resource, jobId, observeConfig);
    }

    private static void runMutation(Runnable operation) {
        ReconciliationMutationGuard.validateMutation();
        operation.run();
        ReconciliationMutationGuard.validateMutation();
    }

    private static void runCheckedMutation(CheckedRunnable operation) throws Exception {
        ReconciliationMutationGuard.validateMutation();
        operation.run();
        ReconciliationMutationGuard.validateMutation();
    }

    private static <T> T callCheckedMutation(Callable<T> operation) throws Exception {
        ReconciliationMutationGuard.validateMutation();
        T result = operation.call();
        ReconciliationMutationGuard.validateMutation();
        return result;
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }
}
