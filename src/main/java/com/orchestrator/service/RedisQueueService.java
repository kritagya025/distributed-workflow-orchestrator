package com.orchestrator.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class RedisQueueService {

    public static final String READY_TASKS_QUEUE_KEY = "orchestrator:tasks:ready";

    private final StringRedisTemplate stringRedisTemplate;

    /**
     * Pushes task execution UUID strings onto the ready queue using Redis LPUSH.
     */
    public void enqueueReadyTasks(List<String> taskIds) {
        if (taskIds == null || taskIds.isEmpty()) {
            return;
        }
        Long queueLength = stringRedisTemplate.opsForList().leftPushAll(READY_TASKS_QUEUE_KEY, taskIds);
        log.info("Enqueued {} READY task(s) to Redis list '{}' (queueLength={})",
                taskIds.size(), READY_TASKS_QUEUE_KEY, queueLength);
    }
}
