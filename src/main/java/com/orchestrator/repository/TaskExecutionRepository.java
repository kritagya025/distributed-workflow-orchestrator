package com.orchestrator.repository;

import com.orchestrator.domain.TaskExecution;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface TaskExecutionRepository extends JpaRepository<TaskExecution, UUID> {

    List<TaskExecution> findAllByWorkflowRunIdOrderByCreatedAtAscTaskKeyAsc(UUID workflowRunId);
}
