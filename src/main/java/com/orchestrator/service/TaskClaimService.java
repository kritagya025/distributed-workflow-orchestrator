package com.orchestrator.service;

import com.orchestrator.domain.TaskExecution;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.WorkflowRunRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class TaskClaimService {

    private final TaskExecutionRepository taskExecutionRepository;
    private final WorkflowRunRepository workflowRunRepository;

    @Transactional
    public Optional<TaskExecution> claimTask(UUID taskId, String workerId, Duration leaseDuration) {
        int updatedRows = taskExecutionRepository.claimTask(taskId, workerId, leaseDuration.toMillis());
        if (updatedRows == 0) {
            log.debug("Task {} was not claimed by worker {} (already claimed or not READY)", taskId, workerId);
            return Optional.empty();
        }

        TaskExecution claimedTask = taskExecutionRepository.findWithWorkflowRunById(taskId).orElse(null);
        if (claimedTask == null) {
            log.warn("Task {} claimed by worker {} could not be reloaded", taskId, workerId);
            return Optional.empty();
        }

        workflowRunRepository.markRunningIfNotRunning(claimedTask.getWorkflowRun().getId());
        log.info("Worker {} claimed task {} (workflowRunId={}, taskKey={}, attempt={})",
                workerId, taskId, claimedTask.getWorkflowRun().getId(),
                claimedTask.getTaskKey(), claimedTask.getAttemptCount());
        return Optional.of(claimedTask);
    }

    @Transactional
    public boolean renewLease(UUID taskId, String workerId, int attemptCount, Duration leaseDuration) {
        int updated = taskExecutionRepository.renewLeaseWithFencing(
                taskId, workerId, attemptCount, leaseDuration.toMillis()
        );
        return updated > 0;
    }
}
