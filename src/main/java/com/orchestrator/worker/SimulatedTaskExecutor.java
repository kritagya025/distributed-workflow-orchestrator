package com.orchestrator.worker;

import lombok.extern.slf4j.Slf4j;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.Map;

@Slf4j
@Component
@Order(Ordered.LOWEST_PRECEDENCE)
public class SimulatedTaskExecutor implements TaskHandler {

    static final long DEFAULT_SLEEP_MS = 150L;

    @Override
    public Map<String, Object> execute(TaskExecutionContext context) {
        Map<String, Object> payload = context.inputPayload() != null ? context.inputPayload() : Map.of();
        long sleepMs = resolveSleepMs(payload.get("sleepMs"));
        boolean shouldFail = resolveBoolean(payload.get("fail"));

        log.info("Executing simulated task taskId={}, taskKey={}, taskType={}, attempt={}, sleepMs={}, fail={}",
                context.taskId(), context.taskKey(), context.taskType(),
                context.attemptCount(), sleepMs, shouldFail);

        if (sleepMs > 0) {
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new TaskExecutionException("Task interrupted while executing taskKey=" + context.taskKey(), ex);
            }
        }

        if (shouldFail) {
            throw new TaskExecutionException("Simulated failure triggered for taskKey=" + context.taskKey());
        }

        log.info("Simulated task succeeded taskId={}, taskKey={}", context.taskId(), context.taskKey());
        return Map.of(
                "status", "SIMULATED_OK",
                "taskKey", context.taskKey(),
                "taskType", context.taskType(),
                "sleptMs", sleepMs
        );
    }

    private static long resolveSleepMs(Object rawSleepMs) {
        if (rawSleepMs == null) {
            return DEFAULT_SLEEP_MS;
        }
        long parsed;
        if (rawSleepMs instanceof Number number) {
            parsed = number.longValue();
        } else {
            try {
                parsed = Long.parseLong(rawSleepMs.toString().trim());
            } catch (NumberFormatException ex) {
                throw new TaskExecutionException("Invalid sleepMs value: " + rawSleepMs, ex);
            }
        }
        return Math.max(0L, parsed);
    }

    private static boolean resolveBoolean(Object rawFail) {
        if (rawFail == null) {
            return false;
        }
        if (rawFail instanceof Boolean bool) {
            return bool;
        }
        return Boolean.parseBoolean(rawFail.toString().trim());
    }
}
