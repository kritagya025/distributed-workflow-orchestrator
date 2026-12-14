package com.orchestrator.worker;

import com.orchestrator.domain.TaskExecution;
import com.orchestrator.domain.WorkflowRun;
import com.orchestrator.service.RedisQueueService;
import com.orchestrator.service.TaskClaimService;
import com.orchestrator.service.TaskCompletionService;
import com.orchestrator.worker.TaskLeaseHeartbeat.HeartbeatSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ScheduledFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WorkerRunnerTest {

    @Mock
    private RedisQueueService redisQueueService;

    @Mock
    private TaskClaimService taskClaimService;

    @Mock
    private TaskCompletionService taskCompletionService;

    @Mock
    private TaskLeaseHeartbeat taskLeaseHeartbeat;

    @Test
    void disabledWorkerDoesNotStartLoops() {
        OrchestratorWorkerProperties props = new OrchestratorWorkerProperties();
        props.setEnabled(false);

        WorkerRunner runner = new WorkerRunner(
                props, redisQueueService, taskClaimService, taskCompletionService, taskLeaseHeartbeat,
                List.of(new SimulatedTaskExecutor())
        );

        runner.start();

        assertThat(runner.isAutoStartup()).isFalse();
        assertThat(runner.isRunning()).isFalse();
        verifyNoInteractions(redisQueueService, taskClaimService, taskCompletionService, taskLeaseHeartbeat);
    }

    @Test
    void processTaskExecutesClaimedTaskStopsHeartbeatAndReportsSuccessWithAttemptCount() {
        OrchestratorWorkerProperties props = new OrchestratorWorkerProperties();
        props.setId("worker-test");
        props.setLeaseDurationSeconds(30);

        UUID runId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();
        WorkflowRun run = WorkflowRun.create("demo", Map.of());
        ReflectionTestUtils.setField(run, "id", runId);

        TaskExecution task = TaskExecution.create(
                run, "step-1", "STEP", 0, Map.of("sleepMs", 0), 3
        );
        ReflectionTestUtils.setField(task, "id", taskId);
        ReflectionTestUtils.setField(task, "attemptCount", 2);

        when(taskClaimService.claimTask(taskId, "worker-test", Duration.ofSeconds(30)))
                .thenReturn(Optional.of(task));

        HeartbeatSession session = spy(new HeartbeatSession());
        ScheduledFuture<?> future = mock(ScheduledFuture.class);
        session.attach(future);
        when(taskLeaseHeartbeat.startHeartbeat(any())).thenReturn(session);

        WorkerRunner runner = new WorkerRunner(
                props, redisQueueService, taskClaimService, taskCompletionService, taskLeaseHeartbeat,
                List.of(new SimulatedTaskExecutor())
        );

        runner.processTask(taskId);

        assertThat(session.isClosed()).isTrue();
        verify(session).close();
        verify(future).cancel(false);
        verify(taskCompletionService).completeTask(eq(taskId), eq(runId), eq("worker-test"), eq(2), any());
    }

    @Test
    void processTaskStopsHeartbeatInFinallyAndRecordsFailureWhenHandlerThrows() {
        OrchestratorWorkerProperties props = new OrchestratorWorkerProperties();
        props.setId("worker-test");
        props.setLeaseDurationSeconds(30);

        UUID runId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();
        WorkflowRun run = WorkflowRun.create("demo", Map.of());
        ReflectionTestUtils.setField(run, "id", runId);

        TaskExecution task = TaskExecution.create(
                run, "step-fail", "STEP", 0, Map.of("sleepMs", 0, "fail", true), 0
        );
        ReflectionTestUtils.setField(task, "id", taskId);
        ReflectionTestUtils.setField(task, "attemptCount", 1);

        when(taskClaimService.claimTask(taskId, "worker-test", Duration.ofSeconds(30)))
                .thenReturn(Optional.of(task));

        HeartbeatSession session = spy(new HeartbeatSession());
        ScheduledFuture<?> future = mock(ScheduledFuture.class);
        session.attach(future);
        when(taskLeaseHeartbeat.startHeartbeat(any())).thenReturn(session);

        WorkerRunner runner = new WorkerRunner(
                props, redisQueueService, taskClaimService, taskCompletionService, taskLeaseHeartbeat,
                List.of(new SimulatedTaskExecutor())
        );

        runner.processTask(taskId);

        assertThat(session.isClosed()).isTrue();
        verify(session).close();
        verify(future).cancel(false);
        verify(taskCompletionService).failTask(eq(taskId), eq("worker-test"), eq(1), any(TaskExecutionException.class));
    }
}
