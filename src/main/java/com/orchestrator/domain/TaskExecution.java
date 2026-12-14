package com.orchestrator.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Entity
@Table(
        name = "task_executions",
        uniqueConstraints = {
                @UniqueConstraint(name = "uk_task_executions_run_key", columnNames = {"workflow_run_id", "task_key"})
        }
)
@Getter
@Setter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class TaskExecution {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "workflow_run_id", nullable = false, updatable = false)
    private WorkflowRun workflowRun;

    @Column(name = "task_key", nullable = false, length = 120)
    private String taskKey;

    @Column(name = "task_type", nullable = false, length = 120)
    private String taskType;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private TaskStatus status;

    @Column(name = "unmet_dependencies", nullable = false)
    private int unmetDependencies;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "input_payload", columnDefinition = "jsonb", nullable = false)
    private Map<String, Object> inputPayload = new HashMap<>();

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "output_payload", columnDefinition = "jsonb")
    private Map<String, Object> outputPayload;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    @Column(name = "max_retries", nullable = false)
    private int maxRetries = 3;

    @Column(name = "idempotency_key", nullable = false, unique = true, length = 255)
    private String idempotencyKey;

    @Column(name = "worker_id", length = 120)
    private String workerId;

    @Column(name = "lease_expires_at")
    private Instant leaseExpiresAt;

    @Column(name = "error_message", columnDefinition = "text")
    private String errorMessage;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public static TaskExecution create(
            WorkflowRun workflowRun,
            String taskKey,
            String taskType,
            int unmetDependencies,
            Map<String, Object> inputPayload,
            int maxRetries
    ) {
        UUID runId = Objects.requireNonNull(workflowRun.getId(), "WorkflowRun ID must be assigned before creating tasks");
        if (unmetDependencies < 0) {
            throw new IllegalArgumentException("unmetDependencies must be >= 0");
        }
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0");
        }

        TaskExecution task = new TaskExecution();
        task.workflowRun = workflowRun;
        task.taskKey = taskKey;
        task.taskType = taskType;
        task.unmetDependencies = unmetDependencies;
        task.status = unmetDependencies == 0 ? TaskStatus.READY : TaskStatus.PENDING;
        task.inputPayload = inputPayload != null ? new HashMap<>(inputPayload) : new HashMap<>();
        task.attemptCount = 0;
        task.maxRetries = maxRetries;
        task.idempotencyKey = runId + ":" + taskKey;
        return task;
    }

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        if (createdAt == null) {
            createdAt = now;
        }
        updatedAt = now;
        if (inputPayload == null) {
            inputPayload = new HashMap<>();
        }
    }

    @PreUpdate
    void onUpdate() {
        updatedAt = Instant.now();
    }
}
