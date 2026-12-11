package com.orchestrator.api;

import com.orchestrator.domain.WorkflowRun;
import com.orchestrator.domain.WorkflowStatus;
import com.orchestrator.service.WorkflowRunDetails;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public record WorkflowRunResponse(
        UUID id,
        String workflowName,
        WorkflowStatus status,
        Map<String, Object> inputPayload,
        Instant createdAt,
        Instant updatedAt,
        List<TaskExecutionResponse> tasks
) {

    public static WorkflowRunResponse from(WorkflowRunDetails details) {
        WorkflowRun run = details.workflowRun();
        Map<UUID, List<String>> dependsOnByTaskId = details.dependsOnByTaskId();
        List<TaskExecutionResponse> taskResponses = details.tasks().stream()
                .map(task -> TaskExecutionResponse.from(
                        task,
                        dependsOnByTaskId.getOrDefault(task.getId(), List.of())
                ))
                .toList();

        return new WorkflowRunResponse(
                run.getId(),
                run.getWorkflowName(),
                run.getStatus(),
                run.getInputPayload(),
                run.getCreatedAt(),
                run.getUpdatedAt(),
                taskResponses
        );
    }
}
