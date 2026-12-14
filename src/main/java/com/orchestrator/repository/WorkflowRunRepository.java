package com.orchestrator.repository;

import com.orchestrator.domain.WorkflowRun;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

public interface WorkflowRunRepository extends JpaRepository<WorkflowRun, UUID> {

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE workflow_runs
            SET status = 'RUNNING',
                updated_at = NOW()
            WHERE id = :workflowRunId
              AND status NOT IN ('RUNNING', 'FAILED')
            """, nativeQuery = true)
    int markRunningIfNotRunning(@Param("workflowRunId") UUID workflowRunId);

    @Query(value = "SELECT id FROM workflow_runs WHERE id = :workflowRunId FOR UPDATE", nativeQuery = true)
    Optional<UUID> lockWorkflowRunForUpdate(@Param("workflowRunId") UUID workflowRunId);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE workflow_runs
            SET status = 'COMPLETED',
                updated_at = NOW()
            WHERE id = :workflowRunId
              AND status = 'RUNNING'
              AND NOT EXISTS (
                  SELECT 1
                  FROM task_executions te
                  WHERE te.workflow_run_id = :workflowRunId
                    AND te.status IN ('PENDING', 'READY', 'RUNNING')
              )
            """, nativeQuery = true)
    int markCompletedIfAllTasksTerminal(@Param("workflowRunId") UUID workflowRunId);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE workflow_runs
            SET status = 'FAILED',
                updated_at = NOW()
            WHERE id = :workflowRunId
              AND status = 'RUNNING'
            """, nativeQuery = true)
    int markFailed(@Param("workflowRunId") UUID workflowRunId);
}
