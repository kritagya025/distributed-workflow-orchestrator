package com.orchestrator.service;

import com.orchestrator.domain.TaskDependency;
import com.orchestrator.domain.TaskExecution;
import com.orchestrator.domain.TaskStatus;
import com.orchestrator.domain.WorkflowRun;
import com.orchestrator.repository.TaskDependencyRepository;
import com.orchestrator.repository.TaskExecutionRepository;
import com.orchestrator.repository.WorkflowRunRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class WorkflowSubmissionService {

    private static final int DEFAULT_MAX_RETRIES = 3;

    private final WorkflowRunRepository workflowRunRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final TaskDependencyRepository taskDependencyRepository;
    private final RedisQueueService redisQueueService;

    public record TaskSpec(
            String taskKey,
            String taskType,
            Map<String, Object> inputPayload,
            Integer maxRetries,
            List<String> dependsOn
    ) {
    }

    public record SubmitWorkflowCommand(
            String workflowName,
            Map<String, Object> inputPayload,
            List<TaskSpec> tasks
    ) {
    }

    @Transactional
    public WorkflowRunDetails submitWorkflow(SubmitWorkflowCommand command) {
        Map<String, NormalizedTask> normalizedTasks = validateAndNormalizeDag(command);

        WorkflowRun workflowRun = workflowRunRepository.save(
                WorkflowRun.create(command.workflowName(), command.inputPayload())
        );

        List<TaskExecution> tasksToPersist = new ArrayList<>(normalizedTasks.size());
        for (NormalizedTask task : normalizedTasks.values()) {
            int unmetDependencies = task.dependsOn().size();
            tasksToPersist.add(TaskExecution.create(
                    workflowRun,
                    task.taskKey(),
                    task.taskType(),
                    unmetDependencies,
                    task.inputPayload(),
                    task.maxRetries()
            ));
        }

        List<TaskExecution> savedTasks = taskExecutionRepository.saveAll(tasksToPersist);
        Map<String, TaskExecution> savedByKey = new LinkedHashMap<>(savedTasks.size());
        for (TaskExecution savedTask : savedTasks) {
            savedByKey.put(savedTask.getTaskKey(), savedTask);
        }

        List<TaskDependency> dependencies = new ArrayList<>();
        Map<UUID, List<String>> dependsOnByTaskId = new HashMap<>();
        for (NormalizedTask task : normalizedTasks.values()) {
            TaskExecution childTask = savedByKey.get(task.taskKey());
            if (!task.dependsOn().isEmpty()) {
                dependsOnByTaskId.put(childTask.getId(), task.dependsOn());
                for (String parentKey : task.dependsOn()) {
                    TaskExecution parentTask = savedByKey.get(parentKey);
                    dependencies.add(new TaskDependency(parentTask, childTask));
                }
            }
        }

        if (!dependencies.isEmpty()) {
            taskDependencyRepository.saveAll(dependencies);
        }

        List<String> readyTaskIds = savedTasks.stream()
                .filter(task -> task.getStatus() == TaskStatus.READY)
                .map(task -> task.getId().toString())
                .toList();

        enqueueReadyTasksAfterCommit(workflowRun.getId(), readyTaskIds);

        return new WorkflowRunDetails(workflowRun, savedTasks, dependsOnByTaskId);
    }

    private void enqueueReadyTasksAfterCommit(UUID workflowRunId, List<String> readyTaskIds) {
        if (readyTaskIds.isEmpty()) {
            return;
        }
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    try {
                        redisQueueService.enqueueReadyTasks(readyTaskIds);
                    } catch (RuntimeException ex) {
                        log.error("Failed to push {} READY task(s) to Redis after committing workflowRunId={}",
                                readyTaskIds.size(), workflowRunId, ex);
                        throw ex;
                    }
                }
            });
        } else {
            redisQueueService.enqueueReadyTasks(readyTaskIds);
        }
    }

    private Map<String, NormalizedTask> validateAndNormalizeDag(SubmitWorkflowCommand command) {
        if (command == null || command.workflowName() == null || command.workflowName().isBlank()) {
            throw new InvalidWorkflowDagException("workflowName must not be blank");
        }
        if (command.tasks() == null || command.tasks().isEmpty()) {
            throw new InvalidWorkflowDagException("Workflow must contain at least one task");
        }

        Map<String, NormalizedTask> tasksByKey = new LinkedHashMap<>();
        for (TaskSpec rawTask : command.tasks()) {
            if (rawTask == null || rawTask.taskKey() == null || rawTask.taskKey().isBlank()) {
                throw new InvalidWorkflowDagException("Each task must define a non-blank taskKey");
            }
            if (rawTask.taskType() == null || rawTask.taskType().isBlank()) {
                throw new InvalidWorkflowDagException("Task '" + rawTask.taskKey() + "' must define a non-blank taskType");
            }

            int maxRetries = rawTask.maxRetries() != null ? rawTask.maxRetries() : DEFAULT_MAX_RETRIES;
            if (maxRetries < 0) {
                throw new InvalidWorkflowDagException("Task '" + rawTask.taskKey() + "' maxRetries must be >= 0");
            }

            List<String> normalizedDeps = normalizeDependencies(rawTask.taskKey(), rawTask.dependsOn());
            Map<String, Object> safePayload = rawTask.inputPayload() != null
                    ? Collections.unmodifiableMap(new LinkedHashMap<>(rawTask.inputPayload()))
                    : Map.of();
            NormalizedTask normalized = new NormalizedTask(
                    rawTask.taskKey(),
                    rawTask.taskType(),
                    safePayload,
                    maxRetries,
                    normalizedDeps
            );

            if (tasksByKey.putIfAbsent(normalized.taskKey(), normalized) != null) {
                throw new InvalidWorkflowDagException("Duplicate taskKey '" + normalized.taskKey() + "' in workflow");
            }
        }

        Map<String, List<String>> childrenByParent = new HashMap<>();
        Map<String, Integer> inDegree = new LinkedHashMap<>();
        for (NormalizedTask task : tasksByKey.values()) {
            inDegree.put(task.taskKey(), task.dependsOn().size());
            for (String parentKey : task.dependsOn()) {
                if (parentKey.equals(task.taskKey())) {
                    throw new InvalidWorkflowDagException("Task '" + task.taskKey() + "' cannot depend on itself");
                }
                if (!tasksByKey.containsKey(parentKey)) {
                    throw new InvalidWorkflowDagException(
                            "Task '" + task.taskKey() + "' depends on unknown parent task '" + parentKey + "'"
                    );
                }
                childrenByParent.computeIfAbsent(parentKey, ignored -> new ArrayList<>()).add(task.taskKey());
            }
        }

        // Kahn's topological traversal verifies acyclicity in O(V + E) without recursion depth limits.
        Deque<String> queue = new ArrayDeque<>();
        for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) {
                queue.add(entry.getKey());
            }
        }

        int visitedCount = 0;
        while (!queue.isEmpty()) {
            String current = queue.poll();
            visitedCount++;
            for (String childKey : childrenByParent.getOrDefault(current, List.of())) {
                int remaining = inDegree.get(childKey) - 1;
                inDegree.put(childKey, remaining);
                if (remaining == 0) {
                    queue.add(childKey);
                }
            }
        }

        if (visitedCount != tasksByKey.size()) {
            List<String> cycleCandidates = inDegree.entrySet().stream()
                    .filter(entry -> entry.getValue() > 0)
                    .map(Map.Entry::getKey)
                    .toList();
            throw new InvalidWorkflowDagException("Workflow DAG contains a cycle involving tasks: " + cycleCandidates);
        }

        return tasksByKey;
    }

    private List<String> normalizeDependencies(String taskKey, List<String> rawDependsOn) {
        if (rawDependsOn == null || rawDependsOn.isEmpty()) {
            return List.of();
        }
        LinkedHashSet<String> deduplicated = new LinkedHashSet<>();
        for (String parentKey : rawDependsOn) {
            if (parentKey == null || parentKey.isBlank()) {
                throw new InvalidWorkflowDagException("Task '" + taskKey + "' contains a blank dependency key");
            }
            deduplicated.add(parentKey);
        }
        return List.copyOf(deduplicated);
    }

    private record NormalizedTask(
            String taskKey,
            String taskType,
            Map<String, Object> inputPayload,
            int maxRetries,
            List<String> dependsOn
    ) {
    }
}
