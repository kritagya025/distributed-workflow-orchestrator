package com.orchestrator.service;

import com.orchestrator.domain.TaskDependency;
import com.orchestrator.domain.TaskExecution;
import com.orchestrator.domain.TaskStatus;
import com.orchestrator.domain.WorkflowRun;
import com.orchestrator.domain.WorkflowStatus;
import com.orchestrator.repository.TaskDependencyRepository;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.WorkflowRunRepository;
import com.orchestrator.service.WorkflowSubmissionService.SubmitWorkflowCommand;
import com.orchestrator.service.WorkflowSubmissionService.TaskSpec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WorkflowSubmissionServiceTest {

    @Mock
    private WorkflowRunRepository workflowRunRepository;

    @Mock
    private TaskExecutionRepository taskExecutionRepository;

    @Mock
    private TaskDependencyRepository taskDependencyRepository;

    @Mock
    private RedisQueueService redisQueueService;

    @InjectMocks
    private WorkflowSubmissionService submissionService;

    @AfterEach
    void cleanupSynchronization() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    void submitWorkflowPersistsDiamondDagAndEnqueuesReadyTasksOnlyAfterCommit() {
        stubRepositoriesWithGeneratedIds();
        TransactionSynchronizationManager.initSynchronization();

        Map<String, Object> workflowInput = new HashMap<>();
        workflowInput.put("batchId", "2026-12-11");
        workflowInput.put("optionalNote", null);

        SubmitWorkflowCommand command = new SubmitWorkflowCommand(
                "etl-pipeline",
                workflowInput,
                List.of(
                        new TaskSpec("extract", "http_fetch", Map.of("url", "https://example.com"), null, List.of()),
                        new TaskSpec("transform-a", "json_parse", Map.of("mode", "fast"), 5, List.of("extract")),
                        new TaskSpec("transform-b", "enrich", null, 2, List.of("extract")),
                        new TaskSpec("load", "postgres_upsert", Map.of("table", "events"), 3,
                                List.of("transform-a", "transform-b"))
                )
        );

        WorkflowRunDetails details = submissionService.submitWorkflow(command);

        assertThat(details.workflowRun().getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(details.workflowRun().getWorkflowName()).isEqualTo("etl-pipeline");
        assertThat(details.tasks()).hasSize(4);

        UUID runId = details.workflowRun().getId();
        Map<String, TaskExecution> byKey = new HashMap<>();
        for (TaskExecution task : details.tasks()) {
            byKey.put(task.getTaskKey(), task);
            assertThat(task.getIdempotencyKey()).isEqualTo(runId + ":" + task.getTaskKey());
        }

        TaskExecution extract = byKey.get("extract");
        assertThat(extract.getStatus()).isEqualTo(TaskStatus.READY);
        assertThat(extract.getUnmetDependencies()).isZero();
        assertThat(extract.getMaxRetries()).isEqualTo(3);

        TaskExecution transformA = byKey.get("transform-a");
        assertThat(transformA.getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(transformA.getUnmetDependencies()).isEqualTo(1);
        assertThat(transformA.getMaxRetries()).isEqualTo(5);

        TaskExecution load = byKey.get("load");
        assertThat(load.getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(load.getUnmetDependencies()).isEqualTo(2);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<TaskDependency>> depsCaptor = ArgumentCaptor.forClass(List.class);
        verify(taskDependencyRepository).saveAll(depsCaptor.capture());
        assertThat(depsCaptor.getValue()).hasSize(4);

        // Before transaction commit, Redis must NOT be called
        verify(redisQueueService, never()).enqueueReadyTasks(anyList());

        // Trigger afterCommit callbacks
        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            sync.afterCommit();
        }

        verify(redisQueueService).enqueueReadyTasks(List.of(extract.getId().toString()));
    }

    @Test
    void submitWorkflowDoesNotPushToRedisOnRollback() {
        stubRepositoriesWithGeneratedIds();
        TransactionSynchronizationManager.initSynchronization();

        SubmitWorkflowCommand command = new SubmitWorkflowCommand(
                "single-task",
                Map.of(),
                List.of(new TaskSpec("step-1", "noop", Map.of(), 1, List.of()))
        );

        submissionService.submitWorkflow(command);

        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            sync.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
        }

        verifyNoInteractions(redisQueueService);
    }

    @Test
    void submitWorkflowDeduplicatesDuplicateDependenciesOnSameTask() {
        stubRepositoriesWithGeneratedIds();

        SubmitWorkflowCommand command = new SubmitWorkflowCommand(
                "dedup-deps",
                null,
                List.of(
                        new TaskSpec("parent", "seed", null, null, null),
                        new TaskSpec("child", "consume", null, null, List.of("parent", "parent"))
                )
        );

        WorkflowRunDetails details = submissionService.submitWorkflow(command);

        TaskExecution child = details.tasks().stream()
                .filter(t -> t.getTaskKey().equals("child"))
                .findFirst()
                .orElseThrow();
        assertThat(child.getUnmetDependencies()).isEqualTo(1);
        assertThat(details.dependsOnByTaskId().get(child.getId())).containsExactly("parent");

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<TaskDependency>> depsCaptor = ArgumentCaptor.forClass(List.class);
        verify(taskDependencyRepository).saveAll(depsCaptor.capture());
        assertThat(depsCaptor.getValue()).hasSize(1);
    }

    @Test
    void submitWorkflowRejectsMissingParentReference() {
        SubmitWorkflowCommand command = new SubmitWorkflowCommand(
                "missing-parent",
                Map.of(),
                List.of(new TaskSpec("child", "echo", Map.of(), 3, List.of("nonexistent")))
        );

        assertThatThrownBy(() -> submissionService.submitWorkflow(command))
                .isInstanceOf(InvalidWorkflowDagException.class)
                .hasMessageContaining("unknown parent task 'nonexistent'");

        verifyNoInteractions(workflowRunRepository, taskExecutionRepository, taskDependencyRepository, redisQueueService);
    }

    @Test
    void submitWorkflowRejectsDuplicateTaskKeys() {
        SubmitWorkflowCommand command = new SubmitWorkflowCommand(
                "dup-keys",
                Map.of(),
                List.of(
                        new TaskSpec("step-1", "echo", Map.of(), 3, List.of()),
                        new TaskSpec("step-1", "echo", Map.of(), 3, List.of())
                )
        );

        assertThatThrownBy(() -> submissionService.submitWorkflow(command))
                .isInstanceOf(InvalidWorkflowDagException.class)
                .hasMessageContaining("Duplicate taskKey 'step-1'");

        verifyNoInteractions(workflowRunRepository, taskExecutionRepository, taskDependencyRepository, redisQueueService);
    }

    @Test
    void submitWorkflowRejectsSelfDependency() {
        SubmitWorkflowCommand command = new SubmitWorkflowCommand(
                "self-loop",
                Map.of(),
                List.of(new TaskSpec("step-1", "echo", Map.of(), 3, List.of("step-1")))
        );

        assertThatThrownBy(() -> submissionService.submitWorkflow(command))
                .isInstanceOf(InvalidWorkflowDagException.class)
                .hasMessageContaining("cannot depend on itself");

        verifyNoInteractions(workflowRunRepository, taskExecutionRepository, taskDependencyRepository, redisQueueService);
    }

    @Test
    void submitWorkflowRejectsCycleInDag() {
        SubmitWorkflowCommand command = new SubmitWorkflowCommand(
                "cyclic-dag",
                Map.of(),
                List.of(
                        new TaskSpec("root", "init", Map.of(), 3, List.of()),
                        new TaskSpec("a", "step", Map.of(), 3, List.of("root", "c")),
                        new TaskSpec("b", "step", Map.of(), 3, List.of("a")),
                        new TaskSpec("c", "step", Map.of(), 3, List.of("b"))
                )
        );

        assertThatThrownBy(() -> submissionService.submitWorkflow(command))
                .isInstanceOf(InvalidWorkflowDagException.class)
                .hasMessageContaining("cycle");

        verifyNoInteractions(workflowRunRepository, taskExecutionRepository, taskDependencyRepository, redisQueueService);
    }

    private void stubRepositoriesWithGeneratedIds() {
        when(workflowRunRepository.save(any(WorkflowRun.class))).thenAnswer(invocation -> {
            WorkflowRun run = invocation.getArgument(0);
            if (run.getId() == null) {
                ReflectionTestUtils.setField(run, "id", UUID.randomUUID());
            }
            return run;
        });

        when(taskExecutionRepository.saveAll(anyList())).thenAnswer(invocation -> {
            List<TaskExecution> tasks = invocation.getArgument(0);
            for (TaskExecution task : tasks) {
                if (task.getId() == null) {
                    ReflectionTestUtils.setField(task, "id", UUID.randomUUID());
                }
            }
            return tasks;
        });
    }
}
