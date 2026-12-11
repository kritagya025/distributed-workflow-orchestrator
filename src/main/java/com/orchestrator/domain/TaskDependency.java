package com.orchestrator.domain;

import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.MapsId;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.springframework.data.domain.Persistable;

import java.util.Objects;
import java.util.UUID;

@Entity
@Table(name = "task_dependencies")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class TaskDependency implements Persistable<TaskDependencyId> {

    @EmbeddedId
    private TaskDependencyId id;

    @MapsId("parentTaskId")
    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "parent_task_id", nullable = false, updatable = false)
    private TaskExecution parentTask;

    @MapsId("childTaskId")
    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "child_task_id", nullable = false, updatable = false)
    private TaskExecution childTask;

    @Transient
    private boolean isNew = true;

    public TaskDependency(TaskExecution parentTask, TaskExecution childTask) {
        UUID parentId = Objects.requireNonNull(parentTask.getId(), "Parent task ID must not be null");
        UUID childId = Objects.requireNonNull(childTask.getId(), "Child task ID must not be null");
        this.parentTask = parentTask;
        this.childTask = childTask;
        this.id = new TaskDependencyId(parentId, childId);
    }

    @Override
    public boolean isNew() {
        return isNew;
    }

    @PostLoad
    @PostPersist
    void markNotNew() {
        this.isNew = false;
    }
}
