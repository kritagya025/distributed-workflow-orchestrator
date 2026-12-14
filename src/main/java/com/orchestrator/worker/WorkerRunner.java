package com.orchestrator.worker;

import com.orchestrator.domain.TaskExecution;
import com.orchestrator.service.RedisQueueService;
import com.orchestrator.service.TaskClaimService;
import com.orchestrator.service.TaskCompletionService;
import com.orchestrator.worker.TaskLeaseHeartbeat.HeartbeatSession;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Component
@RequiredArgsConstructor
public class WorkerRunner implements SmartLifecycle {

    private static final long FAST_EMPTY_POLL_THRESHOLD_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long FAST_RETRY_PAUSE_MS = 250L;

    private final OrchestratorWorkerProperties properties;
    private final RedisQueueService redisQueueService;
    private final TaskClaimService taskClaimService;
    private final TaskCompletionService taskCompletionService;
    private final TaskLeaseHeartbeat taskLeaseHeartbeat;
    private final List<TaskHandler> taskHandlers;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile ExecutorService executorService;

    @Override
    public boolean isAutoStartup() {
        return properties.isEnabled();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 10;
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public void start() {
        if (!properties.isEnabled()) {
            log.info("WorkerRunner disabled (orchestrator.worker.enabled=false)");
            return;
        }
        if (!running.compareAndSet(false, true)) {
            return;
        }

        ExecutorService pool = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("orchestrator-worker-", 0).factory()
        );
        this.executorService = pool;

        for (int slot = 0; slot < properties.getConcurrency(); slot++) {
            final int workerSlot = slot;
            pool.submit(() -> runWorkerLoop(workerSlot));
        }

        log.info("Started WorkerRunner workerId={}, concurrency={}, pollTimeout={}s, leaseDuration={}s, heartbeatInterval={}s",
                properties.getId(), properties.getConcurrency(),
                properties.getPollTimeoutSeconds(), properties.getLeaseDurationSeconds(),
                properties.getHeartbeatIntervalSeconds());
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }

        log.info("Stopping WorkerRunner workerId={}", properties.getId());
        ExecutorService pool = this.executorService;
        if (pool != null) {
            pool.shutdownNow();
            try {
                long awaitSeconds = properties.getPollTimeoutSeconds() + 2;
                if (!pool.awaitTermination(awaitSeconds, TimeUnit.SECONDS)) {
                    log.warn("WorkerRunner workerId={} did not terminate all tasks within {}s",
                            properties.getId(), awaitSeconds);
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
        log.info("WorkerRunner workerId={} stopped", properties.getId());
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }

    void processTask(UUID taskId) {
        Optional<TaskExecution> claimedOpt = taskClaimService.claimTask(
                taskId, properties.getId(), properties.leaseDuration()
        );
        if (claimedOpt.isEmpty()) {
            return;
        }

        TaskExecutionContext context = TaskExecutionContext.from(claimedOpt.get());
        try {
            Map<String, Object> outputPayload;
            try (HeartbeatSession ignored = taskLeaseHeartbeat.startHeartbeat(context)) {
                TaskHandler handler = selectHandler(context.taskType());
                outputPayload = handler.execute(context);
            }
            taskCompletionService.completeTask(
                    context.taskId(),
                    context.workflowRunId(),
                    properties.getId(),
                    context.attemptCount(),
                    outputPayload
            );
        } catch (Exception ex) {
            if (!running.get() && isInterrupted(ex)) {
                log.info("Worker {} interrupted during shutdown while running taskId={} (lease will expire naturally)",
                        properties.getId(), context.taskId());
                return;
            }
            handleTaskFailureSafely(context.taskId(), context.attemptCount(), ex);
        }
    }

    private void runWorkerLoop(int workerSlot) {
        log.debug("Worker loop started slot={}, workerId={}", workerSlot, properties.getId());
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                long startedAt = System.nanoTime();
                Optional<UUID> taskIdOpt = redisQueueService.blockingPopReadyTask(properties.pollTimeout());
                if (taskIdOpt.isEmpty()) {
                    long elapsedNanos = System.nanoTime() - startedAt;
                    if (elapsedNanos < FAST_EMPTY_POLL_THRESHOLD_NANOS && running.get()) {
                        pauseBriefly();
                    }
                    continue;
                }
                processTask(taskIdOpt.get());
            } catch (Exception ex) {
                if (!running.get() || Thread.currentThread().isInterrupted()) {
                    break;
                }
                log.error("Unexpected error in worker loop slot={}, workerId={}", workerSlot, properties.getId(), ex);
                pauseBriefly();
            }
        }
        log.debug("Worker loop exited slot={}, workerId={}", workerSlot, properties.getId());
    }

    private TaskHandler selectHandler(String taskType) {
        return taskHandlers.stream()
                .filter(handler -> handler.supports(taskType))
                .findFirst()
                .orElseThrow(() -> new TaskExecutionException("No TaskHandler registered for taskType=" + taskType));
    }

    private void handleTaskFailureSafely(UUID taskId, int attemptCount, Exception taskFailure) {
        try {
            taskCompletionService.failTask(taskId, properties.getId(), attemptCount, taskFailure);
        } catch (Exception persistenceEx) {
            log.error("Failed to record task failure for taskId={}, workerId={}, attempt={}",
                    taskId, properties.getId(), attemptCount, persistenceEx);
        }
    }

    private void pauseBriefly() {
        try {
            Thread.sleep(FAST_RETRY_PAUSE_MS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean isInterrupted(Throwable throwable) {
        if (Thread.currentThread().isInterrupted()) {
            return true;
        }
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof InterruptedException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
