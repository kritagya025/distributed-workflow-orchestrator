package com.orchestrator.repository;

import com.orchestrator.domain.TaskExecution;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TaskExecutionRepository extends JpaRepository<TaskExecution, UUID> {

    List<TaskExecution> findAllByWorkflowRunIdOrderByCreatedAtAscTaskKeyAsc(UUID workflowRunId);

    @Query("select t from TaskExecution t join fetch t.workflowRun where t.id = :taskId")
    Optional<TaskExecution> findWithWorkflowRunById(@Param("taskId") UUID taskId);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE task_executions
            SET status = 'RUNNING',
                worker_id = :workerId,
                lease_expires_at = NOW() + (:leaseMillis * INTERVAL '1 millisecond'),
                attempt_count = attempt_count + 1,
                updated_at = NOW()
            WHERE id = :taskId
              AND status = 'READY'
            """, nativeQuery = true)
    int claimTask(@Param("taskId") UUID taskId,
                  @Param("workerId") String workerId,
                  @Param("leaseMillis") long leaseMillis);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE task_executions
            SET lease_expires_at = NOW() + (:leaseMillis * INTERVAL '1 millisecond'),
                updated_at = NOW()
            WHERE id = :taskId
              AND status = 'RUNNING'
              AND worker_id = :workerId
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int renewLeaseWithFencing(@Param("taskId") UUID taskId,
                              @Param("workerId") String workerId,
                              @Param("attemptCount") int attemptCount,
                              @Param("leaseMillis") long leaseMillis);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE task_executions
            SET status = 'COMPLETED',
                output_payload = CAST(:outputPayloadJson AS jsonb),
                error_message = NULL,
                lease_expires_at = NULL,
                updated_at = NOW()
            WHERE id = :taskId
              AND status = 'RUNNING'
              AND worker_id = :workerId
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int markCompletedWithFencing(@Param("taskId") UUID taskId,
                                 @Param("workerId") String workerId,
                                 @Param("attemptCount") int attemptCount,
                                 @Param("outputPayloadJson") String outputPayloadJson);

    @Query(value = """
            WITH updated_children AS (
                UPDATE task_executions child
                SET unmet_dependencies = child.unmet_dependencies - 1,
                    status = CASE
                        WHEN child.unmet_dependencies - 1 = 0 THEN 'READY'
                        ELSE child.status
                    END,
                    updated_at = NOW()
                FROM task_dependencies dep
                WHERE dep.parent_task_id = :parentTaskId
                  AND dep.child_task_id = child.id
                  AND child.status = 'PENDING'
                  AND child.unmet_dependencies > 0
                RETURNING child.id, child.status
            )
            SELECT id FROM updated_children WHERE status = 'READY'
            """, nativeQuery = true)
    List<UUID> decrementAndUnlockReadyChildren(@Param("parentTaskId") UUID parentTaskId);

    @Query(value = """
            WITH updated_task AS (
                UPDATE task_executions
                SET status = CASE
                        WHEN attempt_count <= max_retries THEN 'READY'
                        ELSE 'FAILED'
                    END,
                    worker_id = CASE
                        WHEN attempt_count <= max_retries THEN NULL
                        ELSE worker_id
                    END,
                    lease_expires_at = NULL,
                    error_message = :errorMessage,
                    updated_at = NOW()
                WHERE id = :taskId
                  AND status = 'RUNNING'
                  AND worker_id = :workerId
                  AND attempt_count = :attemptCount
                RETURNING id, workflow_run_id, status
            )
            SELECT id AS "id", workflow_run_id AS "workflowRunId", status AS "status" FROM updated_task
            """, nativeQuery = true)
    Optional<TaskFailureOutcome> recordTaskFailureWithFencing(@Param("taskId") UUID taskId,
                                                              @Param("workerId") String workerId,
                                                              @Param("attemptCount") int attemptCount,
                                                              @Param("errorMessage") String errorMessage);

    @Query(value = """
            SELECT id AS "id",
                   workflow_run_id AS "workflowRunId",
                   task_key AS "taskKey",
                   worker_id AS "workerId",
                   attempt_count AS "attemptCount",
                   max_retries AS "maxRetries"
            FROM task_executions
            WHERE status = 'RUNNING'
              AND lease_expires_at < NOW()
            ORDER BY lease_expires_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<ExpiredTaskProjection> findExpiredRunningTasksForUpdate(@Param("batchSize") int batchSize);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE task_executions
            SET status = 'READY',
                worker_id = NULL,
                lease_expires_at = NULL,
                error_message = :errorMessage,
                updated_at = NOW()
            WHERE id = :taskId
              AND status = 'RUNNING'
            """, nativeQuery = true)
    int requeueExpiredTask(@Param("taskId") UUID taskId,
                           @Param("errorMessage") String errorMessage);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE task_executions
            SET status = 'FAILED',
                worker_id = NULL,
                lease_expires_at = NULL,
                error_message = :errorMessage,
                updated_at = NOW()
            WHERE id = :taskId
              AND status = 'RUNNING'
            """, nativeQuery = true)
    int failExpiredTask(@Param("taskId") UUID taskId,
                        @Param("errorMessage") String errorMessage);

    interface TaskFailureOutcome {
        UUID getId();

        UUID getWorkflowRunId();

        String getStatus();
    }

    interface ExpiredTaskProjection {
        UUID getId();

        UUID getWorkflowRunId();

        String getTaskKey();

        String getWorkerId();

        int getAttemptCount();

        int getMaxRetries();
    }
}
