package com.orchestrator.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.TaskExecutionRepository.TaskFailureOutcome;
import com.orchestrator.repository.WorkflowRunRepository;
import com.orchestrator.service.TaskCompletionService.CompletionResult;
import com.orchestrator.worker.TaskExecutionException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TaskCompletionServiceTest {

    @Mock
    private TaskExecutionRepository taskExecutionRepository;

    @Mock
    private WorkflowRunRepository workflowRunRepository;

    @Mock
    private RedisQueueService redisQueueService;

    private TaskCompletionService taskCompletionService;

    @BeforeEach
    void setUp() {
        taskCompletionService = new TaskCompletionService(
                taskExecutionRepository,
                workflowRunRepository,
                redisQueueService,
                new ObjectMapper()
        );
    }

    @AfterEach
    void cleanupSynchronization() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    void completeTaskRejectsMismatchedWorkerIdViaFencingCheck() {
        UUID taskId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        when(taskExecutionRepository.markCompletedWithFencing(eq(taskId), eq("stale-worker"), eq(1), any()))
                .thenReturn(0);

        CompletionResult result = taskCompletionService.completeTask(
                taskId, runId, "stale-worker", 1, Map.of("ok", true)
        );

        assertThat(result.completed()).isFalse();
        assertThat(result.unlockedTaskIds()).isEmpty();
        assertThat(result.workflowCompleted()).isFalse();
        verify(taskExecutionRepository, never()).decrementAndUnlockReadyChildren(any());
        verifyNoInteractions(workflowRunRepository, redisQueueService);
    }

    @Test
    void completeTaskRejectsStaleAttemptCountViaFencingCheckWithoutUnlockingChildren() {
        UUID taskId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        // Same workerId, but stale attemptCount=1 after sweeper recovered and bumped task to attemptCount=2
        when(taskExecutionRepository.markCompletedWithFencing(eq(taskId), eq("worker-1"), eq(1), any()))
                .thenReturn(0);

        CompletionResult result = taskCompletionService.completeTask(
                taskId, runId, "worker-1", 1, Map.of("ok", true)
        );

        assertThat(result.completed()).isFalse();
        assertThat(result.unlockedTaskIds()).isEmpty();
        assertThat(result.workflowCompleted()).isFalse();
        verify(taskExecutionRepository).markCompletedWithFencing(eq(taskId), eq("worker-1"), eq(1), any());
        verify(taskExecutionRepository, never()).decrementAndUnlockReadyChildren(any());
        verifyNoInteractions(workflowRunRepository, redisQueueService);
    }

    @Test
    void completeTaskUnlocksDiamondChildrenAndPushesToRedisOnlyAfterCommit() {
        TransactionSynchronizationManager.initSynchronization();
        UUID taskA = UUID.randomUUID();
        UUID taskB = UUID.randomUUID();
        UUID taskC = UUID.randomUUID();
        UUID taskD = UUID.randomUUID();
        UUID runId = UUID.randomUUID();

        when(taskExecutionRepository.markCompletedWithFencing(eq(taskA), eq("worker-1"), eq(1), any())).thenReturn(1);
        when(taskExecutionRepository.decrementAndUnlockReadyChildren(taskA)).thenReturn(List.of(taskB, taskC));

        // B finishes first: D still has 1 unmet dependency (from C), so nothing unlocked yet
        when(taskExecutionRepository.markCompletedWithFencing(eq(taskB), eq("worker-1"), eq(1), any())).thenReturn(1);
        when(taskExecutionRepository.decrementAndUnlockReadyChildren(taskB)).thenReturn(List.of());

        // C finishes second: D drops 1 -> 0 and is promoted to READY once
        when(taskExecutionRepository.markCompletedWithFencing(eq(taskC), eq("worker-2"), eq(1), any())).thenReturn(1);
        when(taskExecutionRepository.decrementAndUnlockReadyChildren(taskC)).thenReturn(List.of(taskD));

        CompletionResult resA = taskCompletionService.completeTask(taskA, runId, "worker-1", 1, Map.of("step", "A"));
        CompletionResult resB = taskCompletionService.completeTask(taskB, runId, "worker-1", 1, Map.of("step", "B"));
        CompletionResult resC = taskCompletionService.completeTask(taskC, runId, "worker-2", 1, Map.of("step", "C"));

        assertThat(resA.unlockedTaskIds()).containsExactly(taskB, taskC);
        assertThat(resB.unlockedTaskIds()).isEmpty();
        assertThat(resC.unlockedTaskIds()).containsExactly(taskD);

        verify(redisQueueService, never()).enqueueReadyTasks(anyList());

        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            sync.afterCommit();
        }

        verify(redisQueueService).enqueueReadyTasks(List.of(taskB.toString(), taskC.toString()));
        verify(redisQueueService).enqueueReadyTasks(List.of(taskD.toString()));
    }

    @Test
    void completeTaskMarksWorkflowCompletedWhenFinalLeafFinishes() {
        UUID leafTaskId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();

        when(taskExecutionRepository.markCompletedWithFencing(eq(leafTaskId), eq("worker-1"), eq(1), any())).thenReturn(1);
        when(taskExecutionRepository.decrementAndUnlockReadyChildren(leafTaskId)).thenReturn(List.of());
        when(workflowRunRepository.lockWorkflowRunForUpdate(runId)).thenReturn(Optional.of(runId));
        when(workflowRunRepository.markCompletedIfAllTasksTerminal(runId)).thenReturn(1);

        CompletionResult result = taskCompletionService.completeTask(
                leafTaskId, runId, "worker-1", 1, Map.of("done", true)
        );

        assertThat(result.completed()).isTrue();
        assertThat(result.unlockedTaskIds()).isEmpty();
        assertThat(result.workflowCompleted()).isTrue();
        verify(workflowRunRepository).lockWorkflowRunForUpdate(runId);
        verify(workflowRunRepository).markCompletedIfAllTasksTerminal(runId);
        verifyNoInteractions(redisQueueService);
    }

    @Test
    void failTaskReEnqueuesReadyAfterCommitWhenRetriesRemain() {
        TransactionSynchronizationManager.initSynchronization();
        UUID taskId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();

        TaskFailureOutcome outcome = mock(TaskFailureOutcome.class);
        when(outcome.getStatus()).thenReturn("READY");
        when(taskExecutionRepository.recordTaskFailureWithFencing(eq(taskId), eq("worker-1"), eq(1), any()))
                .thenReturn(Optional.of(outcome));

        taskCompletionService.failTask(taskId, "worker-1", 1, new TaskExecutionException("transient error"));

        verify(workflowRunRepository, never()).markFailed(runId);
        verify(redisQueueService, never()).enqueueReadyTasks(anyList());

        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            sync.afterCommit();
        }
        verify(redisQueueService).enqueueReadyTasks(List.of(taskId.toString()));
    }

    @Test
    void failTaskMarksWorkflowFailedWhenNoRetriesRemain() {
        UUID taskId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();

        TaskFailureOutcome outcome = mock(TaskFailureOutcome.class);
        when(outcome.getStatus()).thenReturn("FAILED");
        when(outcome.getWorkflowRunId()).thenReturn(runId);
        when(taskExecutionRepository.recordTaskFailureWithFencing(eq(taskId), eq("worker-1"), eq(4), any()))
                .thenReturn(Optional.of(outcome));

        taskCompletionService.failTask(taskId, "worker-1", 4, new TaskExecutionException("fatal error"));

        verify(workflowRunRepository).markFailed(runId);
        verifyNoInteractions(redisQueueService);
    }

    @Test
    void failTaskIgnoresStaleAttemptViaFencingCheck() {
        UUID taskId = UUID.randomUUID();
        when(taskExecutionRepository.recordTaskFailureWithFencing(eq(taskId), eq("worker-1"), eq(1), any()))
                .thenReturn(Optional.empty());

        taskCompletionService.failTask(taskId, "worker-1", 1, new TaskExecutionException("stale failure"));

        verifyNoInteractions(workflowRunRepository, redisQueueService);
    }
}
