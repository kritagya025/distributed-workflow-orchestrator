package com.orchestrator.worker;

import com.orchestrator.domain.TaskExecution;

import java.util.Map;
import java.util.UUID;

public record TaskExecutionContext(
        UUID taskId,
        UUID workflowRunId,
        String taskKey,
        String taskType,
        Map<String, Object> inputPayload,
        int attemptCount
) {

    public static TaskExecutionContext from(TaskExecution task) {
        return new TaskExecutionContext(
                task.getId(),
                task.getWorkflowRun().getId(),
                task.getTaskKey(),
                task.getTaskType(),
                task.getInputPayload() != null ? task.getInputPayload() : Map.of(),
                task.getAttemptCount()
        );
    }
}
