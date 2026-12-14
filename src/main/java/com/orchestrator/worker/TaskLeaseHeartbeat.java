package com.orchestrator.worker;

import com.orchestrator.service.TaskClaimService;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Component
public class TaskLeaseHeartbeat {

    private final OrchestratorWorkerProperties properties;
    private final TaskClaimService taskClaimService;
    private final ScheduledExecutorService scheduler;
    private final boolean ownsScheduler;

    @Autowired
    public TaskLeaseHeartbeat(OrchestratorWorkerProperties properties, TaskClaimService taskClaimService) {
        this(
                properties,
                taskClaimService,
                Executors.newSingleThreadScheduledExecutor(
                        Thread.ofPlatform().daemon(true).name("orchestrator-lease-heartbeat").factory()
                ),
                true
        );
    }

    TaskLeaseHeartbeat(
            OrchestratorWorkerProperties properties,
            TaskClaimService taskClaimService,
            ScheduledExecutorService scheduler,
            boolean ownsScheduler
    ) {
        this.properties = properties;
        this.taskClaimService = taskClaimService;
        this.scheduler = scheduler;
        this.ownsScheduler = ownsScheduler;
    }

    public HeartbeatSession startHeartbeat(TaskExecutionContext context) {
        HeartbeatSession session = new HeartbeatSession();
        long intervalSeconds = properties.getHeartbeatIntervalSeconds();
        ScheduledFuture<?> future = scheduler.scheduleAtFixedRate(
                () -> renewOnce(context, session),
                intervalSeconds,
                intervalSeconds,
                TimeUnit.SECONDS
        );
        session.attach(future);
        return session;
    }

    void renewOnce(TaskExecutionContext context, HeartbeatSession session) {
        if (session.isClosed()) {
            return;
        }
        try {
            boolean renewed = taskClaimService.renewLease(
                    context.taskId(),
                    properties.getId(),
                    context.attemptCount(),
                    properties.leaseDuration()
            );
            if (!renewed) {
                log.warn("Lost lease during heartbeat for taskId={}, taskKey={}, workerId={}, attempt={}; stopping heartbeat",
                        context.taskId(), context.taskKey(), properties.getId(), context.attemptCount());
                session.close();
            } else {
                log.debug("Renewed lease for taskId={}, workerId={}, attempt={}",
                        context.taskId(), properties.getId(), context.attemptCount());
            }
        } catch (Exception ex) {
            log.warn("Heartbeat lease renewal failed for taskId={}, workerId={}, attempt={}: {}",
                    context.taskId(), properties.getId(), context.attemptCount(), ex.getMessage());
        }
    }

    @PreDestroy
    public void shutdown() {
        if (ownsScheduler) {
            scheduler.shutdownNow();
        }
    }

    public static final class HeartbeatSession implements AutoCloseable {

        private final AtomicBoolean closed = new AtomicBoolean(false);
        private volatile ScheduledFuture<?> future;

        void attach(ScheduledFuture<?> future) {
            this.future = future;
            if (closed.get() && future != null) {
                future.cancel(false);
            }
        }

        public boolean isClosed() {
            return closed.get();
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                ScheduledFuture<?> scheduled = this.future;
                if (scheduled != null) {
                    scheduled.cancel(false);
                }
            }
        }
    }
}
