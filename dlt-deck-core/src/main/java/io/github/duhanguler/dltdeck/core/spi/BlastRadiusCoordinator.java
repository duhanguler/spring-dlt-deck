package io.github.duhanguler.dltdeck.core.spi;

import io.github.duhanguler.dltdeck.core.policy.BlastRadiusGuard;
import java.util.UUID;

/**
 * Hexagonal SPI for sliding-window blast-radius circuit breaking across single-pod (in-memory)
 * or multi-pod (JDBC / Redis Lua) deployments.
 */
public interface BlastRadiusCoordinator {

    BlastRadiusGuard.BlastRadiusDecision recordPublished(UUID planId);

    BlastRadiusGuard.BlastRadiusDecision recordCorrelatedReDlt(UUID planId);

    BlastRadiusGuard.BlastRadiusDecision evaluate(UUID planId);

    void reset(UUID planId);
}
