package com.orchestrator.service;

import com.orchestrator.domain.TaskExecution;
import com.orchestrator.domain.WorkflowRun;

import java.util.List;
import java.util.Map;
import java.util.UUID;

public record WorkflowRunDetails(
        WorkflowRun workflowRun,
        List<TaskExecution> tasks,
        Map<UUID, List<String>> dependsOnByTaskId
) {
}
