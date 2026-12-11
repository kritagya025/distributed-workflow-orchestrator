package com.orchestrator.service;

import java.util.UUID;

public class WorkflowNotFoundException extends RuntimeException {

    public WorkflowNotFoundException(UUID workflowRunId) {
        super("Workflow run not found: " + workflowRunId);
    }
}
