package com.orchestrator.api;

import com.orchestrator.service.WorkflowSubmissionService;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.Map;

public record TaskDefinitionRequest(
        @NotBlank(message = "taskKey must not be blank")
        @Size(max = 120, message = "taskKey must not exceed 120 characters")
        String taskKey,

        @NotBlank(message = "taskType must not be blank")
        @Size(max = 120, message = "taskType must not exceed 120 characters")
        String taskType,

        Map<String, Object> inputPayload,

        @Min(value = 0, message = "maxRetries must be >= 0")
        Integer maxRetries,

        List<@NotBlank(message = "dependsOn entries must not be blank") String> dependsOn
) {

    public WorkflowSubmissionService.TaskSpec toSpec() {
        return new WorkflowSubmissionService.TaskSpec(
                taskKey,
                taskType,
                inputPayload,
                maxRetries,
                dependsOn
        );
    }
}
