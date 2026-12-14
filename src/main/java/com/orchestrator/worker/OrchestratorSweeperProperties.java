package com.orchestrator.worker;

import jakarta.validation.constraints.Min;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "orchestrator.sweeper")
public class OrchestratorSweeperProperties {

    private boolean enabled = true;

    @Min(100)
    private long intervalMs = 5000;

    @Min(1)
    private int batchSize = 50;
}
