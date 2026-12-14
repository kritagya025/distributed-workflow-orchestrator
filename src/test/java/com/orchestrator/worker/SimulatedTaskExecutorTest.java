package com.orchestrator.worker;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SimulatedTaskExecutorTest {

    private final SimulatedTaskExecutor executor = new SimulatedTaskExecutor();

    @Test
    void executesSuccessfullyWithDefaultDelayWhenNoDirectivesProvided() {
        TaskExecutionContext context = new TaskExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), "charge", "PAYMENT", Map.of(), 1
        );

        Map<String, Object> output = executor.execute(context);

        assertThat(output)
                .containsEntry("status", "SIMULATED_OK")
                .containsEntry("taskKey", "charge")
                .containsEntry("sleptMs", SimulatedTaskExecutor.DEFAULT_SLEEP_MS);
    }

    @Test
    void throwsTaskExecutionExceptionWhenFailDirectiveIsTrue() {
        TaskExecutionContext context = new TaskExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), "bad-step", "STEP",
                Map.of("sleepMs", 0, "fail", true), 1
        );

        assertThatThrownBy(() -> executor.execute(context))
                .isInstanceOf(TaskExecutionException.class)
                .hasMessageContaining("Simulated failure triggered for taskKey=bad-step");
    }
}
