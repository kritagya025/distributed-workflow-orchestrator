package com.orchestrator.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.TaskExecutionRepository.TaskFailureOutcome;
import com.orchestrator.repository.WorkflowRunRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class TaskCompletionService {

    private static final int MAX_ERROR_LENGTH = 4000;

    private final TaskExecutionRepository taskExecutionRepository;
    private final WorkflowRunRepository workflowRunRepository;
    private final RedisQueueService redisQueueService;
    private final ObjectMapper objectMapper;

    public record CompletionResult(
            boolean completed,
            List<UUID> unlockedTaskIds,
            boolean workflowCompleted
    ) {
        public static CompletionResult fencedOut() {
            return new CompletionResult(false, List.of(), false);
        }
    }

    @Transactional
    public CompletionResult completeTask(
            UUID taskId,
            UUID workflowRunId,
            String workerId,
            int attemptCount,
            Map<String, Object> outputPayload
    ) {
        String outputJson = serializeOutputPayload(outputPayload);
        int updated = taskExecutionRepository.markCompletedWithFencing(taskId, workerId, attemptCount, outputJson);
        if (updated == 0) {
            log.warn("Fencing check rejected completion for taskId={}, workerId={}, attempt={}: task is no longer RUNNING for this worker attempt",
                    taskId, workerId, attemptCount);
            return CompletionResult.fencedOut();
        }

        List<UUID> unlockedChildIds = taskExecutionRepository.decrementAndUnlockReadyChildren(taskId);
        boolean workflowCompleted = false;

        if (!unlockedChildIds.isEmpty()) {
            List<String> readyTaskIds = unlockedChildIds.stream().map(UUID::toString).toList();
            TransactionAfterCommitSupport.runAfterCommit(
                    () -> redisQueueService.enqueueReadyTasks(readyTaskIds),
                    ex -> log.error("Failed to push {} unlocked READY task(s) to Redis after taskId={} commit",
                            readyTaskIds.size(), taskId, ex)
            );
        } else {
            // Serialize concurrent leaf completions on the parent workflow run row.
            workflowRunRepository.lockWorkflowRunForUpdate(workflowRunId);
            workflowCompleted = workflowRunRepository.markCompletedIfAllTasksTerminal(workflowRunId) > 0;
        }

        log.info("Worker {} completed taskId={} (attempt={}, unlockedChildren={}, workflowCompleted={})",
                workerId, taskId, attemptCount, unlockedChildIds.size(), workflowCompleted);
        return new CompletionResult(true, unlockedChildIds, workflowCompleted);
    }

    @Transactional
    public void failTask(UUID taskId, String workerId, int attemptCount, Throwable error) {
        String errorMessage = formatErrorMessage(error);
        Optional<TaskFailureOutcome> outcomeOpt = taskExecutionRepository.recordTaskFailureWithFencing(
                taskId, workerId, attemptCount, errorMessage
        );

        if (outcomeOpt.isEmpty()) {
            log.warn("Fencing check rejected failure update for taskId={}, workerId={}, attempt={}: task is no longer RUNNING for this worker attempt",
                    taskId, workerId, attemptCount);
            return;
        }

        TaskFailureOutcome outcome = outcomeOpt.get();
        if ("READY".equals(outcome.getStatus())) {
            TransactionAfterCommitSupport.runAfterCommit(
                    () -> redisQueueService.enqueueReadyTasks(List.of(taskId.toString())),
                    ex -> log.error("Failed to re-enqueue taskId={} to Redis after failure commit", taskId, ex)
            );
            log.warn("Task {} failed on worker {} (attempt={}) and was re-queued READY for retry: {}",
                    taskId, workerId, attemptCount, errorMessage);
        } else {
            workflowRunRepository.markFailed(outcome.getWorkflowRunId());
            log.error("Task {} permanently FAILED on worker {} (attempt={}); marked workflowRunId={} FAILED: {}",
                    taskId, workerId, attemptCount, outcome.getWorkflowRunId(), errorMessage);
        }
    }

    private String serializeOutputPayload(Map<String, Object> outputPayload) {
        if (outputPayload == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(outputPayload);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize task output payload", ex);
        }
    }

    private String formatErrorMessage(Throwable error) {
        if (error == null) {
            return "Unknown task execution failure";
        }
        String type = error.getClass().getSimpleName();
        String msg = error.getMessage();
        String combined = (msg != null && !msg.isBlank()) ? type + ": " + msg : type;
        if (combined.length() > MAX_ERROR_LENGTH) {
            return combined.substring(0, MAX_ERROR_LENGTH);
        }
        return combined;
    }
}
