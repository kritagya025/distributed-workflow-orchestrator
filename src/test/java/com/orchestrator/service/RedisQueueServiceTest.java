package com.orchestrator.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RedisQueueServiceTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    @Mock
    private ListOperations<String, String> listOperations;

    @InjectMocks
    private RedisQueueService redisQueueService;

    @Test
    void enqueueReadyTasksPushesAllIdsViaLpush() {
        List<String> taskIds = List.of("id-1", "id-2");
        when(stringRedisTemplate.opsForList()).thenReturn(listOperations);
        when(listOperations.leftPushAll(RedisQueueService.READY_TASKS_QUEUE_KEY, taskIds)).thenReturn(2L);

        redisQueueService.enqueueReadyTasks(taskIds);

        verify(listOperations).leftPushAll("orchestrator:tasks:ready", taskIds);
    }

    @Test
    void enqueueReadyTasksSkipsEmptyOrNullLists() {
        redisQueueService.enqueueReadyTasks(List.of());
        redisQueueService.enqueueReadyTasks(null);

        verifyNoInteractions(stringRedisTemplate);
    }

    @Test
    void blockingPopReadyTaskReturnsUuidWhenPresent() {
        UUID taskId = UUID.randomUUID();
        Duration timeout = Duration.ofSeconds(5);
        when(stringRedisTemplate.opsForList()).thenReturn(listOperations);
        when(listOperations.rightPop(RedisQueueService.READY_TASKS_QUEUE_KEY, timeout))
                .thenReturn(taskId.toString());

        Optional<UUID> popped = redisQueueService.blockingPopReadyTask(timeout);

        assertThat(popped).contains(taskId);
    }

    @Test
    void blockingPopReadyTaskReturnsEmptyOnTimeoutOrMalformedUuid() {
        Duration timeout = Duration.ofSeconds(5);
        when(stringRedisTemplate.opsForList()).thenReturn(listOperations);
        when(listOperations.rightPop(RedisQueueService.READY_TASKS_QUEUE_KEY, timeout))
                .thenReturn(null)
                .thenReturn("not-a-uuid")
                .thenThrow(new QueryTimeoutException("BRPOP timeout"))
                .thenThrow(new RedisConnectionFailureException("Connection closed"));

        assertThat(redisQueueService.blockingPopReadyTask(timeout)).isEmpty();
        assertThat(redisQueueService.blockingPopReadyTask(timeout)).isEmpty();
        assertThat(redisQueueService.blockingPopReadyTask(timeout)).isEmpty();
        assertThat(redisQueueService.blockingPopReadyTask(timeout)).isEmpty();
    }
}
