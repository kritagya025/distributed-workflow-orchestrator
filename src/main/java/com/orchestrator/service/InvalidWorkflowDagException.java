package com.orchestrator.service;

public class InvalidWorkflowDagException extends RuntimeException {

    public InvalidWorkflowDagException(String message) {
        super(message);
    }
}
