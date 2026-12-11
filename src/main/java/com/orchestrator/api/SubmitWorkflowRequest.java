package com.orchestrator.api;

import com.orchestrator.service.WorkflowSubmissionService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.Map;

public record SubmitWorkflowRequest(
        @NotBlank(message = "workflowName must not be blank")
        @Size(max = 120, message = "workflowName must not exceed 120 characters")
        String workflowName,

        Map<String, Object> inputPayload,

        @NotEmpty(message = "tasks must contain at least one task")
        List<@NotNull(message = "task entry must not be null") @Valid TaskDefinitionRequest> tasks
) {

    public WorkflowSubmissionService.SubmitWorkflowCommand toCommand() {
        return new WorkflowSubmissionService.SubmitWorkflowCommand(
                workflowName,
                inputPayload,
                tasks.stream().map(TaskDefinitionRequest::toSpec).toList()
        );
    }
}
