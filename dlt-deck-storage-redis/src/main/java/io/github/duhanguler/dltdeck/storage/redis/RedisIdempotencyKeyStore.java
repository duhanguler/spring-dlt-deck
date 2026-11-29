package io.github.duhanguler.dltdeck.storage.redis;

import io.github.duhanguler.dltdeck.core.spi.IdempotencyKeyStore;
import java.time.Duration;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Atomic Redis {@code SET NX EX} {@link IdempotencyKeyStore} for cluster-wide consumer deduplication
 * across {@code INDETERMINATE} crash recoveries and pod restarts.
 */
public final class RedisIdempotencyKeyStore implements IdempotencyKeyStore {

    private static final String KEY_PREFIX = "dltdeck:idem:";

    private final StringRedisTemplate redisTemplate;
    private final Duration keyTtl;

    public RedisIdempotencyKeyStore(StringRedisTemplate redisTemplate, Duration keyTtl) {
        if (keyTtl.isNegative() || keyTtl.isZero()) {
            throw new IllegalArgumentException("keyTtl must be positive");
        }
        this.redisTemplate = redisTemplate;
        this.keyTtl = keyTtl;
    }

    @Override
    public boolean markIfAbsent(String idempotencyKey) {
        Boolean acquired = redisTemplate.opsForValue().setIfAbsent(KEY_PREFIX + idempotencyKey, "1", keyTtl);
        return Boolean.TRUE.equals(acquired);
    }
}
