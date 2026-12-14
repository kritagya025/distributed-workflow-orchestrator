package com.orchestrator.service;

import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.TaskExecutionRepository.ExpiredTaskProjection;
import com.orchestrator.repository.WorkflowRunRepository;
import com.orchestrator.service.LeaseSweeperService.SweepResult;
import com.orchestrator.worker.OrchestratorSweeperProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class LeaseSweeperServiceTest {

    @Mock
    private TaskExecutionRepository taskExecutionRepository;

    @Mock
    private WorkflowRunRepository workflowRunRepository;

    @Mock
    private RedisQueueService redisQueueService;

    private OrchestratorSweeperProperties sweeperProperties;
    private LeaseSweeperService leaseSweeperService;

    @BeforeEach
    void setUp() {
        sweeperProperties = new OrchestratorSweeperProperties();
        sweeperProperties.setBatchSize(50);
        leaseSweeperService = new LeaseSweeperService(
                taskExecutionRepository,
                workflowRunRepository,
                redisQueueService,
                sweeperProperties
        );
    }

    @AfterEach
    void cleanupSynchronization() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    void sweepExpiredLeasesRequeuesTasksWithRemainingRetriesAfterCommit() {
        TransactionSynchronizationManager.initSynchronization();
        UUID taskId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();

        ExpiredTaskProjection expired = mock(ExpiredTaskProjection.class);
        when(expired.getId()).thenReturn(taskId);
        when(expired.getWorkflowRunId()).thenReturn(runId);
        when(expired.getTaskKey()).thenReturn("charge-card");
        when(expired.getWorkerId()).thenReturn("worker-dead");
        when(expired.getAttemptCount()).thenReturn(3);
        when(expired.getMaxRetries()).thenReturn(3); // boundary: 3 <= 3 still has retry left

        when(taskExecutionRepository.findExpiredRunningTasksForUpdate(50)).thenReturn(List.of(expired));
        when(taskExecutionRepository.requeueExpiredTask(
                taskId,
                "Lease expired on worker worker-dead; requeued by sweeper"
        )).thenReturn(1);

        SweepResult result = leaseSweeperService.sweepExpiredLeases();

        assertThat(result.requeuedCount()).isEqualTo(1);
        assertThat(result.failedCount()).isZero();
        verify(taskExecutionRepository).requeueExpiredTask(
                taskId,
                "Lease expired on worker worker-dead; requeued by sweeper"
        );
        verifyNoInteractions(workflowRunRepository);
        verify(redisQueueService, never()).enqueueReadyTasks(anyList());

        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            sync.afterCommit();
        }
        verify(redisQueueService).enqueueReadyTasks(List.of(taskId.toString()));
    }

    @Test
    void sweepExpiredLeasesMarksTaskAndWorkflowFailedWhenRetriesExhausted() {
        TransactionSynchronizationManager.initSynchronization();
        UUID taskId = UUID.randomUUID();
        UUID runId = UUID.randomUUID();

        ExpiredTaskProjection expired = mock(ExpiredTaskProjection.class);
        when(expired.getId()).thenReturn(taskId);
        when(expired.getWorkflowRunId()).thenReturn(runId);
        when(expired.getTaskKey()).thenReturn("reserve-item");
        when(expired.getWorkerId()).thenReturn("worker-dead");
        when(expired.getAttemptCount()).thenReturn(4);
        when(expired.getMaxRetries()).thenReturn(3); // 4 > 3: retries exhausted

        when(taskExecutionRepository.findExpiredRunningTasksForUpdate(50)).thenReturn(List.of(expired));
        when(workflowRunRepository.lockWorkflowRunForUpdate(runId)).thenReturn(Optional.of(runId));
        when(taskExecutionRepository.failExpiredTask(eq(taskId), contains("max retries exhausted"))).thenReturn(1);

        SweepResult result = leaseSweeperService.sweepExpiredLeases();

        assertThat(result.requeuedCount()).isZero();
        assertThat(result.failedCount()).isEqualTo(1);
        verify(workflowRunRepository).lockWorkflowRunForUpdate(runId);
        verify(taskExecutionRepository).failExpiredTask(eq(taskId), contains("Lease expired on worker worker-dead"));
        verify(workflowRunRepository).markFailed(runId);

        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            sync.afterCommit();
        }
        verifyNoInteractions(redisQueueService);
    }

    @Test
    void sweepExpiredLeasesReturnsZeroWhenNothingExpired() {
        when(taskExecutionRepository.findExpiredRunningTasksForUpdate(50)).thenReturn(List.of());

        SweepResult result = leaseSweeperService.sweepExpiredLeases();

        assertThat(result).isEqualTo(new SweepResult(0, 0));
        verify(taskExecutionRepository, never()).requeueExpiredTask(any(), any());
        verify(taskExecutionRepository, never()).failExpiredTask(any(), any());
        verifyNoInteractions(workflowRunRepository, redisQueueService);
    }
}
