package com.orchestrator.worker;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.UUID;

@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "orchestrator.worker")
public class OrchestratorWorkerProperties {

    private boolean enabled = true;

    private String id = defaultWorkerId();

    @Min(1)
    private long pollTimeoutSeconds = 5;

    @Min(1)
    private long leaseDurationSeconds = 30;

    @Min(1)
    private long heartbeatIntervalSeconds = 10;

    @Min(1)
    private int concurrency = 2;

    @AssertTrue(message = "orchestrator.worker.heartbeat-interval-seconds must be less than orchestrator.worker.lease-duration-seconds")
    public boolean isHeartbeatShorterThanLease() {
        return heartbeatIntervalSeconds < leaseDurationSeconds;
    }

    public void setId(String id) {
        if (id != null && !id.isBlank()) {
            this.id = id.trim();
        }
    }

    public Duration pollTimeout() {
        return Duration.ofSeconds(pollTimeoutSeconds);
    }

    public Duration leaseDuration() {
        return Duration.ofSeconds(leaseDurationSeconds);
    }

    public Duration heartbeatInterval() {
        return Duration.ofSeconds(heartbeatIntervalSeconds);
    }

    private static String defaultWorkerId() {
        return "worker-" + UUID.randomUUID().toString().substring(0, 8);
    }
}
