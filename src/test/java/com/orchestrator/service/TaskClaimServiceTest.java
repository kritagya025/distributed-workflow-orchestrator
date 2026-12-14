package com.orchestrator.service;

import com.orchestrator.domain.TaskExecution;
import com.orchestrator.domain.WorkflowRun;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.WorkflowRunRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TaskClaimServiceTest {

    @Mock
    private TaskExecutionRepository taskExecutionRepository;

    @Mock
    private WorkflowRunRepository workflowRunRepository;

    @InjectMocks
    private TaskClaimService taskClaimService;

    @Test
    void claimTaskSucceedsOnceReturnsAttemptCountAndRejectsSecondClaim() {
        UUID runId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();
        Duration lease = Duration.ofSeconds(30);

        WorkflowRun run = WorkflowRun.create("checkout", Map.of());
        ReflectionTestUtils.setField(run, "id", runId);

        TaskExecution task = TaskExecution.create(run, "charge", "PAYMENT", 0, Map.of(), 3);
        ReflectionTestUtils.setField(task, "id", taskId);
        ReflectionTestUtils.setField(task, "attemptCount", 1);

        when(taskExecutionRepository.claimTask(taskId, "worker-1", 30_000L)).thenReturn(1);
        when(taskExecutionRepository.claimTask(taskId, "worker-2", 30_000L)).thenReturn(0);
        when(taskExecutionRepository.findWithWorkflowRunById(taskId)).thenReturn(Optional.of(task));

        Optional<TaskExecution> firstClaim = taskClaimService.claimTask(taskId, "worker-1", lease);
        Optional<TaskExecution> secondClaim = taskClaimService.claimTask(taskId, "worker-2", lease);

        assertThat(firstClaim).contains(task);
        assertThat(firstClaim.orElseThrow().getAttemptCount()).isEqualTo(1);
        assertThat(secondClaim).isEmpty();
        verify(workflowRunRepository).markRunningIfNotRunning(runId);
    }

    @Test
    void claimTaskSkipsWorkflowUpdateWhenTaskAlreadyClaimed() {
        UUID taskId = UUID.randomUUID();
        when(taskExecutionRepository.claimTask(taskId, "worker-1", 30_000L)).thenReturn(0);

        Optional<TaskExecution> claimed = taskClaimService.claimTask(taskId, "worker-1", Duration.ofSeconds(30));

        assertThat(claimed).isEmpty();
        verifyNoInteractions(workflowRunRepository);
    }

    @Test
    void renewLeaseDelegatesFencedUpdateToRepository() {
        UUID taskId = UUID.randomUUID();
        when(taskExecutionRepository.renewLeaseWithFencing(taskId, "worker-1", 2, 30_000L)).thenReturn(1);
        when(taskExecutionRepository.renewLeaseWithFencing(taskId, "worker-1", 1, 30_000L)).thenReturn(0);

        assertThat(taskClaimService.renewLease(taskId, "worker-1", 2, Duration.ofSeconds(30))).isTrue();
        assertThat(taskClaimService.renewLease(taskId, "worker-1", 1, Duration.ofSeconds(30))).isFalse();
    }
}
