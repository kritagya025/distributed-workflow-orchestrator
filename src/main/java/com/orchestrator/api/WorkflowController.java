package com.orchestrator.api;

import com.orchestrator.service.WorkflowQueryService;
import com.orchestrator.service.WorkflowRunDetails;
import com.orchestrator.service.WorkflowSubmissionService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.net.URI;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/workflows")
@RequiredArgsConstructor
public class WorkflowController {

    private final WorkflowSubmissionService workflowSubmissionService;
    private final WorkflowQueryService workflowQueryService;

    @PostMapping
    public ResponseEntity<WorkflowRunResponse> submitWorkflow(@Valid @RequestBody SubmitWorkflowRequest request) {
        WorkflowRunDetails details = workflowSubmissionService.submitWorkflow(request.toCommand());
        WorkflowRunResponse response = WorkflowRunResponse.from(details);

        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}")
                .buildAndExpand(response.id())
                .toUri();

        return ResponseEntity.created(location).body(response);
    }

    @GetMapping("/{id}")
    public ResponseEntity<WorkflowRunResponse> getWorkflow(@PathVariable UUID id) {
        WorkflowRunDetails details = workflowQueryService.getWorkflowRun(id);
        return ResponseEntity.ok(WorkflowRunResponse.from(details));
    }
}
