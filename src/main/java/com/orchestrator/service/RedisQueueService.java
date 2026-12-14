package com.orchestrator.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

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

    /**
     * Blocks up to {@code timeout} waiting to pop a task UUID from the ready queue via Redis BRPOP.
     */
    public Optional<UUID> blockingPopReadyTask(Duration timeout) {
        if (Thread.currentThread().isInterrupted()) {
            return Optional.empty();
        }
        try {
            String rawTaskId = stringRedisTemplate.opsForList().rightPop(READY_TASKS_QUEUE_KEY, timeout);
            if (rawTaskId == null || rawTaskId.isBlank()) {
                return Optional.empty();
            }
            return Optional.of(UUID.fromString(rawTaskId.trim()));
        } catch (IllegalArgumentException ex) {
            log.warn("Ignoring malformed task UUID popped from Redis list '{}': {}",
                    READY_TASKS_QUEUE_KEY, ex.getMessage());
            return Optional.empty();
        } catch (QueryTimeoutException ex) {
            if (isInterrupted(ex)) {
                Thread.currentThread().interrupt();
            } else {
                log.debug("Redis BRPOP timed out on '{}' after {}", READY_TASKS_QUEUE_KEY, timeout);
            }
            return Optional.empty();
        } catch (RedisConnectionFailureException ex) {
            if (isInterrupted(ex)) {
                Thread.currentThread().interrupt();
                log.debug("Redis BRPOP interrupted during shutdown");
            } else {
                log.warn("Redis connection unavailable while polling '{}': {}",
                        READY_TASKS_QUEUE_KEY, ex.getMessage());
            }
            return Optional.empty();
        } catch (DataAccessException ex) {
            if (isInterrupted(ex)) {
                Thread.currentThread().interrupt();
                log.debug("Redis BRPOP interrupted during shutdown");
            } else {
                log.warn("Redis error while polling '{}': {}", READY_TASKS_QUEUE_KEY, ex.getMessage());
            }
            return Optional.empty();
        }
    }

    private static boolean isInterrupted(Throwable throwable) {
        if (Thread.currentThread().isInterrupted()) {
            return true;
        }
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof InterruptedException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
