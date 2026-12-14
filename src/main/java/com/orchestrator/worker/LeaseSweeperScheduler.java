package com.orchestrator.worker;

import com.orchestrator.service.LeaseSweeperService;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@EnableScheduling
@ConditionalOnProperty(name = "orchestrator.sweeper.enabled", havingValue = "true", matchIfMissing = true)
@RequiredArgsConstructor
public class LeaseSweeperScheduler {

    private final LeaseSweeperService leaseSweeperService;

    @Scheduled(fixedDelayString = "${orchestrator.sweeper.interval-ms:5000}")
    public void sweepExpiredLeases() {
        leaseSweeperService.sweepExpiredLeases();
    }
}
