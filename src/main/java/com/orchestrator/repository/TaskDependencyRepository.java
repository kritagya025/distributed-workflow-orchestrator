package com.orchestrator.repository;

import com.orchestrator.domain.TaskDependency;
import com.orchestrator.domain.TaskDependencyId;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface TaskDependencyRepository extends JpaRepository<TaskDependency, TaskDependencyId> {

    @Query("""
            select td from TaskDependency td
            join fetch td.parentTask p
            join fetch td.childTask c
            where c.workflowRun.id = :workflowRunId
            """)
    List<TaskDependency> findAllWithTasksByWorkflowRunId(@Param("workflowRunId") UUID workflowRunId);
}
