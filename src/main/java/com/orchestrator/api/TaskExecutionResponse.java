package com.orchestrator.api;

import com.orchestrator.domain.TaskExecution;
import com.orchestrator.domain.TaskStatus;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public record TaskExecutionResponse(
        UUID id,
        String taskKey,
        String taskType,
        TaskStatus status,
        int unmetDependencies,
        List<String> dependsOn,
        Map<String, Object> inputPayload,
        Map<String, Object> outputPayload,
        int attemptCount,
        int maxRetries,
        String idempotencyKey,
        String workerId,
        Instant leaseExpiresAt,
        String errorMessage,
        Instant createdAt,
        Instant updatedAt
) {

    public static TaskExecutionResponse from(TaskExecution task, List<String> dependsOn) {
        return new TaskExecutionResponse(
                task.getId(),
                task.getTaskKey(),
                task.getTaskType(),
                task.getStatus(),
                task.getUnmetDependencies(),
                dependsOn != null ? List.copyOf(dependsOn) : List.of(),
                task.getInputPayload(),
                task.getOutputPayload(),
                task.getAttemptCount(),
                task.getMaxRetries(),
                task.getIdempotencyKey(),
                task.getWorkerId(),
                task.getLeaseExpiresAt(),
                task.getErrorMessage(),
                task.getCreatedAt(),
                task.getUpdatedAt()
        );
    }
}
