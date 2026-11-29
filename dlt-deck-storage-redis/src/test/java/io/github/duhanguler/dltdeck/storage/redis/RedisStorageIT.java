package io.github.duhanguler.dltdeck.storage.redis;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class RedisStorageIT {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @Test
    void coordinatesBlastRadiusAcrossTwoPodsViaLuaAndDeduplicatesIdempotencyKeysWithTtl() throws Exception {
        var config = new RedisStandaloneConfiguration(REDIS.getHost(), REDIS.getMappedPort(6379));
        LettuceConnectionFactory factory = new LettuceConnectionFactory(config);
        factory.afterPropertiesSet();
        try {
            StringRedisTemplate template = new StringRedisTemplate(factory);
            Instant[] nowRef = {Instant.parse("2026-11-29T12:00:00Z")};
            Clock clock = new Clock() {
                @Override
                public ZoneId getZone() {
                    return ZoneOffset.UTC;
                }

                @Override
                public Clock withZone(ZoneId zone) {
                    return this;
                }

                @Override
                public Instant instant() {
                    return nowRef[0];
                }
            };

            // 1. Two independent pods sharing cluster-wide blast-radius circuit breaker via Redis Lua
            var podA = new RedisLuaBlastRadiusCoordinator(template, clock, 4, 0.25, Duration.ofMinutes(5));
            var podB = new RedisLuaBlastRadiusCoordinator(template, clock, 4, 0.25, Duration.ofMinutes(5));
            UUID planId = UUID.randomUUID();

            assertThat(podA.recordPublished(planId).tripped()).isFalse();
            assertThat(podA.recordPublished(planId).tripped()).isFalse();
            assertThat(podB.recordCorrelatedReDlt(planId).tripped()).isFalse(); // 3 samples < windowSize 4
            var eval = podB.recordCorrelatedReDlt(planId); // 4 samples: 2/4 = 0.50 > 0.25 -> BREACHED across pods!
            assertThat(eval.tripped()).isTrue();
            assertThat(eval.sampleCount()).isEqualTo(4);
            assertThat(eval.observedRatio()).isEqualTo(0.5);

            // Reset clears circuit across both pods
            podA.reset(planId);
            var afterReset = podB.recordPublished(planId);
            assertThat(afterReset.tripped()).isFalse();
            assertThat(afterReset.sampleCount()).isEqualTo(1);

            // 2. Cluster-wide SET NX EX idempotency key store
            var storePodA = new RedisIdempotencyKeyStore(template, Duration.ofMillis(350));
            var storePodB = new RedisIdempotencyKeyStore(template, Duration.ofMillis(350));
            String key = "replay-idem-" + UUID.randomUUID();

            assertThat(storePodA.markIfAbsent(key)).isTrue();
            assertThat(storePodB.markIfAbsent(key)).isFalse();

            Thread.sleep(450L);
            assertThat(storePodB.markIfAbsent(key)).isTrue();
        } finally {
            factory.destroy();
        }
    }
}
