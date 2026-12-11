package com.orchestrator.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.domain.TaskExecution;
import com.orchestrator.domain.WorkflowRun;
import com.orchestrator.service.InvalidWorkflowDagException;
import com.orchestrator.service.WorkflowNotFoundException;
import com.orchestrator.service.WorkflowQueryService;
import com.orchestrator.service.WorkflowRunDetails;
import com.orchestrator.service.WorkflowSubmissionService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(WorkflowController.class)
class WorkflowControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private WorkflowSubmissionService workflowSubmissionService;

    @MockitoBean
    private WorkflowQueryService workflowQueryService;

    @Test
    void postWorkflowReturns201CreatedWithLocationAndTasks() throws Exception {
        UUID runId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();
        WorkflowRun run = WorkflowRun.create("order-fulfillment", Map.of("orderId", "ord-42"));
        ReflectionTestUtils.setField(run, "id", runId);
        ReflectionTestUtils.setField(run, "createdAt", Instant.parse("2026-12-11T05:00:00Z"));
        ReflectionTestUtils.setField(run, "updatedAt", Instant.parse("2026-12-11T05:00:00Z"));

        TaskExecution task = TaskExecution.create(run, "reserve-stock", "inventory_reserve", 0, Map.of("sku", "A1"), 3);
        ReflectionTestUtils.setField(task, "id", taskId);
        ReflectionTestUtils.setField(task, "createdAt", Instant.parse("2026-12-11T05:00:00Z"));
        ReflectionTestUtils.setField(task, "updatedAt", Instant.parse("2026-12-11T05:00:00Z"));

        when(workflowSubmissionService.submitWorkflow(any()))
                .thenReturn(new WorkflowRunDetails(run, List.of(task), Map.of()));

        String body = objectMapper.writeValueAsString(Map.of(
                "workflowName", "order-fulfillment",
                "inputPayload", Map.of("orderId", "ord-42"),
                "tasks", List.of(Map.of(
                        "taskKey", "reserve-stock",
                        "taskType", "inventory_reserve",
                        "inputPayload", Map.of("sku", "A1"),
                        "maxRetries", 3,
                        "dependsOn", List.of()
                ))
        ));

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", "http://localhost/api/v1/workflows/" + runId))
                .andExpect(jsonPath("$.id").value(runId.toString()))
                .andExpect(jsonPath("$.workflowName").value("order-fulfillment"))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.tasks[0].id").value(taskId.toString()))
                .andExpect(jsonPath("$.tasks[0].status").value("READY"))
                .andExpect(jsonPath("$.tasks[0].idempotencyKey").value(runId + ":reserve-stock"));
    }

    @Test
    void postWorkflowRejectsValidationErrorsWith400() throws Exception {
        String body = """
                {
                  "workflowName": " ",
                  "tasks": []
                }
                """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.fieldErrors.workflowName").exists())
                .andExpect(jsonPath("$.fieldErrors.tasks").exists());
    }

    @Test
    void postWorkflowReturns400OnInvalidDag() throws Exception {
        when(workflowSubmissionService.submitWorkflow(any()))
                .thenThrow(new InvalidWorkflowDagException("Workflow DAG contains a cycle involving tasks: [a, b]"));

        String body = """
                {
                  "workflowName": "broken",
                  "tasks": [
                    {"taskKey": "a", "taskType": "step", "dependsOn": ["b"]},
                    {"taskKey": "b", "taskType": "step", "dependsOn": ["a"]}
                  ]
                }
                """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("Workflow DAG contains a cycle involving tasks: [a, b]"));
    }

    @Test
    void getWorkflowReturns200WhenFound() throws Exception {
        UUID runId = UUID.randomUUID();
        UUID parentId = UUID.randomUUID();
        UUID childId = UUID.randomUUID();

        WorkflowRun run = WorkflowRun.create("sample", Map.of());
        ReflectionTestUtils.setField(run, "id", runId);

        TaskExecution parent = TaskExecution.create(run, "fetch", "http", 0, Map.of(), 3);
        ReflectionTestUtils.setField(parent, "id", parentId);

        TaskExecution child = TaskExecution.create(run, "save", "db", 1, Map.of(), 3);
        ReflectionTestUtils.setField(child, "id", childId);

        when(workflowQueryService.getWorkflowRun(runId))
                .thenReturn(new WorkflowRunDetails(run, List.of(parent, child), Map.of(childId, List.of("fetch"))));

        mockMvc.perform(get("/api/v1/workflows/{id}", runId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(runId.toString()))
                .andExpect(jsonPath("$.tasks[0].taskKey").value("fetch"))
                .andExpect(jsonPath("$.tasks[0].status").value("READY"))
                .andExpect(jsonPath("$.tasks[1].taskKey").value("save"))
                .andExpect(jsonPath("$.tasks[1].status").value("PENDING"))
                .andExpect(jsonPath("$.tasks[1].dependsOn[0]").value("fetch"));
    }

    @Test
    void getWorkflowReturns404WhenMissing() throws Exception {
        UUID runId = UUID.randomUUID();
        when(workflowQueryService.getWorkflowRun(runId)).thenThrow(new WorkflowNotFoundException(runId));

        mockMvc.perform(get("/api/v1/workflows/{id}", runId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.message").value("Workflow run not found: " + runId));
    }

    @Test
    void getWorkflowReturns400OnMalformedUuid() throws Exception {
        mockMvc.perform(get("/api/v1/workflows/not-a-uuid"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }
}
