package com.voteprocessor.service;

import com.voteprocessor.outbox.OutboxRelayProperties;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

/**
 * Isolated Redis counter service. Keeping it in a separate Spring bean is
 * required for Resilience4j AOP to intercept the @CircuitBreaker annotation
 * (AOP does not work on self-invocation within the same bean).
 */
@Service
@Slf4j
public class RedisCounterService {

    /**
     * Atomically apply a counter increment at most once per outbox record.
     *
     * KEYS[1] = results hash (poll:{pollId}:results)
     * KEYS[2] = idempotency marker (outbox:applied:{outboxId})
     * ARGV[1] = optionId
     * ARGV[2] = marker TTL in seconds
     *
     * The marker is written first. If the subsequent HINCRBY fails, the marker
     * is removed again so the event remains retryable and the increment is not
     * silently lost. This avoids the marker-after ordering bug where a failed
     * marker write would allow a retry to increment the counter twice.
     *
     * Returns exactly 1 when this call incremented the counter, and 0 when the
     * outbox row had already been applied. The actual HINCRBY counter value is
     * deliberately not returned: pre-existing counters may be zero or negative.
     */
    private static final DefaultRedisScript<Long> INCREMENT_IDEMPOTENT_SCRIPT =
            new DefaultRedisScript<>("""
                    local markerSet = redis.call('SET', KEYS[2], '1', 'NX', 'EX', ARGV[2])
                    if not markerSet then
                        return 0
                    end

                    local incrementOk, incrementError = pcall(function()
                        return redis.call('HINCRBY', KEYS[1], ARGV[1], 1)
                    end)

                    if not incrementOk then
                        redis.call('DEL', KEYS[2])
                        return redis.error_reply(
                            'outbox counter increment failed: ' .. tostring(incrementError))
                    end

                    return 1
                    """, Long.class);

    private final RedisTemplate<String, String> redisTemplate;
    private final OutboxRelayProperties properties;

    public RedisCounterService(
            @Qualifier("redisTemplate")
            RedisTemplate<String, String> redisTemplate,
            OutboxRelayProperties properties
    ) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
    }

    /**
     * Idempotent counter update used by the outbox relay.
     *
     * The circuit breaker is applied to this active method. When the circuit is
     * open, Resilience4j throws CallNotPermittedException; the relay records a
     * failed attempt and leaves the outbox row retryable. There is deliberately
     * no fallback, because a fallback would falsely signal success and could
     * cause the row to be marked DONE without touching Redis.
     *
     * Other Redis exceptions also propagate to the relay for retry handling.
     */
    @CircuitBreaker(name = "redis")
    public boolean incrementCounterIdempotent(UUID outboxId, UUID pollId, String optionId) {
        String resultsKey = "poll:" + pollId + ":results";
        String idempotencyKey = "outbox:applied:" + outboxId;

        Long result = redisTemplate.execute(
                INCREMENT_IDEMPOTENT_SCRIPT,
                List.of(resultsKey, idempotencyKey),
                optionId,
                Long.toString(properties.resolvedIdempotencyMarkerTtlSeconds()));

        boolean incremented = interpretResult(result, outboxId);

        if (incremented) {
            log.debug("Redis HINCRBY {} {} 1 (outbox {})", resultsKey, optionId, outboxId);
        } else {
            log.debug("Outbox {} already applied to Redis — skipping counter increment", outboxId);
        }
        return incremented;
    }

    static boolean interpretResult(Long result, UUID outboxId) {
        if (result == null) {
            throw new IllegalStateException(
                    "Redis idempotent increment script returned no result for outbox " + outboxId);
        }
        if (result == 1L) {
            return true;
        }
        if (result == 0L) {
            return false;
        }
        throw new IllegalStateException(
                "Unexpected Redis idempotent increment result " + result
                        + " for outbox " + outboxId + " (expected 0 or 1)");
    }
}
