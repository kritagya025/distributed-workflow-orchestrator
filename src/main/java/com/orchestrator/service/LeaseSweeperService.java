package com.orchestrator.service;

import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.TaskExecutionRepository.ExpiredTaskProjection;
import com.orchestrator.repository.WorkflowRunRepository;
import com.orchestrator.worker.OrchestratorSweeperProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class LeaseSweeperService {

    private final TaskExecutionRepository taskExecutionRepository;
    private final WorkflowRunRepository workflowRunRepository;
    private final RedisQueueService redisQueueService;
    private final OrchestratorSweeperProperties sweeperProperties;

    public record SweepResult(int requeuedCount, int failedCount) {
    }

    @Transactional
    public SweepResult sweepExpiredLeases() {
        List<ExpiredTaskProjection> expiredTasks =
                taskExecutionRepository.findExpiredRunningTasksForUpdate(sweeperProperties.getBatchSize());

        if (expiredTasks.isEmpty()) {
            return new SweepResult(0, 0);
        }

        List<String> requeueTaskIds = new ArrayList<>();
        int failedCount = 0;

        for (ExpiredTaskProjection task : expiredTasks) {
            String previousWorker = task.getWorkerId() != null ? task.getWorkerId() : "unknown";
            if (task.getAttemptCount() <= task.getMaxRetries()) {
                String errorMessage = "Lease expired on worker " + previousWorker + "; requeued by sweeper";
                int updated = taskExecutionRepository.requeueExpiredTask(task.getId(), errorMessage);
                if (updated > 0) {
                    requeueTaskIds.add(task.getId().toString());
                    log.info("Sweeper requeued expired taskId={} (taskKey={}, workflowRunId={}, previousWorker={}, attempt={}, maxRetries={})",
                            task.getId(), task.getTaskKey(), task.getWorkflowRunId(),
                            previousWorker, task.getAttemptCount(), task.getMaxRetries());
                }
            } else {
                String errorMessage = "Lease expired on worker " + previousWorker
                        + "; max retries exhausted (attempt " + task.getAttemptCount()
                        + ", maxRetries " + task.getMaxRetries() + ")";
                workflowRunRepository.lockWorkflowRunForUpdate(task.getWorkflowRunId());
                int updated = taskExecutionRepository.failExpiredTask(task.getId(), errorMessage);
                if (updated > 0) {
                    workflowRunRepository.markFailed(task.getWorkflowRunId());
                    failedCount++;
                    log.warn("Sweeper marked expired taskId={} FAILED (taskKey={}, workflowRunId={}, previousWorker={}, attempt={}, maxRetries={}); marked workflow FAILED",
                            task.getId(), task.getTaskKey(), task.getWorkflowRunId(),
                            previousWorker, task.getAttemptCount(), task.getMaxRetries());
                }
            }
        }

        if (!requeueTaskIds.isEmpty()) {
            List<String> idsToEnqueue = List.copyOf(requeueTaskIds);
            TransactionAfterCommitSupport.runAfterCommit(
                    () -> redisQueueService.enqueueReadyTasks(idsToEnqueue),
                    ex -> log.error("Sweeper failed to re-enqueue {} recovered task(s) to Redis after commit",
                            idsToEnqueue.size(), ex)
            );
        }

        return new SweepResult(requeueTaskIds.size(), failedCount);
    }
}
