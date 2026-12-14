package com.orchestrator.worker;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties({
        OrchestratorWorkerProperties.class,
        OrchestratorSweeperProperties.class
})
public class WorkerConfig {
}
