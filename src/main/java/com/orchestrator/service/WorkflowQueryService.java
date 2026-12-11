package com.orchestrator.service;

import com.orchestrator.domain.TaskDependency;
import com.orchestrator.domain.TaskExecution;
import com.orchestrator.domain.WorkflowRun;
import com.orchestrator.repository.TaskDependencyRepository;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.WorkflowRunRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class WorkflowQueryService {

    private final WorkflowRunRepository workflowRunRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final TaskDependencyRepository taskDependencyRepository;

    @Transactional(readOnly = true)
    public WorkflowRunDetails getWorkflowRun(UUID workflowRunId) {
        WorkflowRun workflowRun = workflowRunRepository.findById(workflowRunId)
                .orElseThrow(() -> new WorkflowNotFoundException(workflowRunId));

        List<TaskExecution> tasks = taskExecutionRepository
                .findAllByWorkflowRunIdOrderByCreatedAtAscTaskKeyAsc(workflowRunId);

        List<TaskDependency> dependencies = taskDependencyRepository
                .findAllWithTasksByWorkflowRunId(workflowRunId);

        Map<UUID, List<String>> dependsOnByTaskId = new HashMap<>();
        for (TaskDependency dependency : dependencies) {
            dependsOnByTaskId
                    .computeIfAbsent(dependency.getChildTask().getId(), ignored -> new ArrayList<>())
                    .add(dependency.getParentTask().getTaskKey());
        }

        return new WorkflowRunDetails(workflowRun, tasks, dependsOnByTaskId);
    }
}
