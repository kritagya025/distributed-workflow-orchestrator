package com.orchestrator.worker;

import com.orchestrator.service.TaskClaimService;
import com.orchestrator.worker.TaskLeaseHeartbeat.HeartbeatSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TaskLeaseHeartbeatTest {

    @Mock
    private TaskClaimService taskClaimService;

    @Mock
    private ScheduledExecutorService scheduler;

    @Test
    void startAndCloseCancelsScheduledHeartbeatCleanly() {
        OrchestratorWorkerProperties props = new OrchestratorWorkerProperties();
        props.setId("worker-1");
        props.setHeartbeatIntervalSeconds(10);
        props.setLeaseDurationSeconds(30);

        ScheduledFuture<?> future = mock(ScheduledFuture.class);
        doReturn(future).when(scheduler).scheduleAtFixedRate(any(Runnable.class), eq(10L), eq(10L), eq(TimeUnit.SECONDS));

        TaskLeaseHeartbeat heartbeat = new TaskLeaseHeartbeat(props, taskClaimService, scheduler, false);
        TaskExecutionContext context = new TaskExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), "step-1", "SIM", Map.of(), 1
        );

        HeartbeatSession session = heartbeat.startHeartbeat(context);
        assertThat(session.isClosed()).isFalse();

        session.close();

        assertThat(session.isClosed()).isTrue();
        verify(future).cancel(false);
    }

    @Test
    void renewOnceStopsHeartbeatWhenLeaseLost() {
        OrchestratorWorkerProperties props = new OrchestratorWorkerProperties();
        props.setId("worker-1");
        props.setLeaseDurationSeconds(30);

        ScheduledFuture<?> future = mock(ScheduledFuture.class);
        doReturn(future).when(scheduler).scheduleAtFixedRate(any(Runnable.class), eq(10L), eq(10L), eq(TimeUnit.SECONDS));

        TaskLeaseHeartbeat heartbeat = new TaskLeaseHeartbeat(props, taskClaimService, scheduler, false);
        TaskExecutionContext context = new TaskExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), "step-1", "SIM", Map.of(), 2
        );
        when(taskClaimService.renewLease(context.taskId(), "worker-1", 2, Duration.ofSeconds(30)))
                .thenReturn(false);

        HeartbeatSession session = heartbeat.startHeartbeat(context);
        heartbeat.renewOnce(context, session);

        assertThat(session.isClosed()).isTrue();
        verify(future).cancel(false);

        // Subsequent tick after close is a no-op
        heartbeat.renewOnce(context, session);
        verify(taskClaimService).renewLease(context.taskId(), "worker-1", 2, Duration.ofSeconds(30));
    }

    @Test
    void orchestratorWorkerPropertiesEnforcesHeartbeatShorterThanLease() {
        OrchestratorWorkerProperties props = new OrchestratorWorkerProperties();
        props.setHeartbeatIntervalSeconds(10);
        props.setLeaseDurationSeconds(30);
        assertThat(props.isHeartbeatShorterThanLease()).isTrue();

        props.setHeartbeatIntervalSeconds(30);
        assertThat(props.isHeartbeatShorterThanLease()).isFalse();

        verifyNoInteractions(taskClaimService, scheduler);
    }
}
