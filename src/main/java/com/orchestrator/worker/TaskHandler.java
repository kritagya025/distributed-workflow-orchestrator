package com.orchestrator.worker;

import java.util.Map;

public interface TaskHandler {

    /**
     * Indicates whether this handler supports the given {@code taskType}.
     */
    default boolean supports(String taskType) {
        return true;
    }

    /**
     * Executes a claimed task and returns an optional JSON-serializable output payload.
     */
    Map<String, Object> execute(TaskExecutionContext context);
}
