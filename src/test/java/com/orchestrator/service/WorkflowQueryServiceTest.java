package com.orchestrator.service;

import com.orchestrator.domain.TaskDependency;
import com.orchestrator.domain.TaskExecution;
import com.orchestrator.domain.WorkflowRun;
import com.orchestrator.repository.TaskDependencyRepository;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.WorkflowRunRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WorkflowQueryServiceTest {

    @Mock
    private WorkflowRunRepository workflowRunRepository;

    @Mock
    private TaskExecutionRepository taskExecutionRepository;

    @Mock
    private TaskDependencyRepository taskDependencyRepository;

    @InjectMocks
    private WorkflowQueryService queryService;

    @Test
    void getWorkflowRunReturnsRunTasksAndDependencies() {
        UUID runId = UUID.randomUUID();
        WorkflowRun run = WorkflowRun.create("report-gen", Map.of("tenant", "acme"));
        ReflectionTestUtils.setField(run, "id", runId);

        TaskExecution parent = TaskExecution.create(run, "query", "sql", 0, Map.of(), 3);
        ReflectionTestUtils.setField(parent, "id", UUID.randomUUID());

        TaskExecution child = TaskExecution.create(run, "render", "pdf", 1, Map.of(), 3);
        ReflectionTestUtils.setField(child, "id", UUID.randomUUID());

        TaskDependency edge = new TaskDependency(parent, child);

        when(workflowRunRepository.findById(runId)).thenReturn(Optional.of(run));
        when(taskExecutionRepository.findAllByWorkflowRunIdOrderByCreatedAtAscTaskKeyAsc(runId))
                .thenReturn(List.of(parent, child));
        when(taskDependencyRepository.findAllWithTasksByWorkflowRunId(runId))
                .thenReturn(List.of(edge));

        WorkflowRunDetails details = queryService.getWorkflowRun(runId);

        assertThat(details.workflowRun()).isSameAs(run);
        assertThat(details.tasks()).containsExactly(parent, child);
        assertThat(details.dependsOnByTaskId().get(child.getId())).containsExactly("query");
        assertThat(details.dependsOnByTaskId()).doesNotContainKey(parent.getId());
    }

    @Test
    void getWorkflowRunThrowsNotFoundWhenMissing() {
        UUID missingId = UUID.randomUUID();
        when(workflowRunRepository.findById(missingId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> queryService.getWorkflowRun(missingId))
                .isInstanceOf(WorkflowNotFoundException.class)
                .hasMessageContaining(missingId.toString());
    }
}
