package io.github.duhanguler.dltdeck.storage.redis;

import io.github.duhanguler.dltdeck.core.policy.BlastRadiusGuard;
import io.github.duhanguler.dltdeck.core.spi.BlastRadiusCoordinator;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

/**
 * Atomic Lua-scripted cluster-wide sliding-window {@link BlastRadiusCoordinator} backed by Redis.
 * Ensures multi-pod publish and correlated re-DLT events share a single exact sliding window.
 */
public final class RedisLuaBlastRadiusCoordinator implements BlastRadiusCoordinator {

    private static final String ZSET_PREFIX = "dltdeck:blastradius:";
    private static final String SEQ_PREFIX = "dltdeck:blastradius:seq:";

    private final StringRedisTemplate redisTemplate;
    private final Clock clock;
    private final int windowSize;
    private final double maxReDltRatio;
    private final Duration retentionWindow;
    private final DefaultRedisScript<List> blastRadiusScript;

    public RedisLuaBlastRadiusCoordinator(
            StringRedisTemplate redisTemplate,
            Clock clock,
            int windowSize,
            double maxReDltRatio,
            Duration retentionWindow) {
        BlastRadiusGuard.validateConfig(windowSize, maxReDltRatio, retentionWindow);
        this.redisTemplate = redisTemplate;
        this.clock = clock;
        this.windowSize = windowSize;
        this.maxReDltRatio = maxReDltRatio;
        this.retentionWindow = retentionWindow;
        this.blastRadiusScript = new DefaultRedisScript<>();
        this.blastRadiusScript.setLocation(new ClassPathResource("dltdeck/redis/blast_radius.lua"));
        this.blastRadiusScript.setResultType(List.class);
    }

    @Override
    public BlastRadiusGuard.BlastRadiusDecision recordPublished(UUID planId) {
        return execute(planId, "RECORD", false);
    }

    @Override
    public BlastRadiusGuard.BlastRadiusDecision recordCorrelatedReDlt(UUID planId) {
        return execute(planId, "RECORD", true);
    }

    @Override
    public BlastRadiusGuard.BlastRadiusDecision evaluate(UUID planId) {
        return execute(planId, "EVAL", false);
    }

    @Override
    public void reset(UUID planId) {
        redisTemplate.delete(List.of(ZSET_PREFIX + planId, SEQ_PREFIX + planId));
    }

    private BlastRadiusGuard.BlastRadiusDecision execute(UUID planId, String action, boolean isReDlt) {
        long nowMs = Instant.now(clock).toEpochMilli();
        long retentionMs = retentionWindow.toMillis();
        long cutoffMs = nowMs - retentionMs;
        long ttlMs = Math.max(retentionMs * 2L, 60_000L);
        int maxHistory = windowSize * 4;

        List<?> raw = redisTemplate.execute(
                blastRadiusScript,
                List.of(ZSET_PREFIX + planId, SEQ_PREFIX + planId),
                Long.toString(nowMs),
                Long.toString(cutoffMs),
                Integer.toString(maxHistory),
                Long.toString(ttlMs),
                action,
                isReDlt ? "1" : "0");

        List<Boolean> flags = new ArrayList<>();
        if (raw != null) {
            for (Object entry : raw) {
                if (entry != null) {
                    String s = String.valueOf(entry);
                    flags.add(s.endsWith(":1"));
                }
            }
        }
        return BlastRadiusGuard.evaluateFlags(planId, flags, windowSize, maxReDltRatio);
    }
}
