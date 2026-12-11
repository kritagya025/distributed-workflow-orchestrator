package com.orchestrator.repository;

import com.orchestrator.domain.WorkflowRun;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface WorkflowRunRepository extends JpaRepository<WorkflowRun, UUID> {
}
