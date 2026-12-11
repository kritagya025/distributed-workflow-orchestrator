package com.orchestrator.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.UUID;

@Embeddable
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor
@EqualsAndHashCode
public class TaskDependencyId implements Serializable {

    @Column(name = "parent_task_id", nullable = false)
    private UUID parentTaskId;

    @Column(name = "child_task_id", nullable = false)
    private UUID childTaskId;
}
