package io.github.duhanguler.dltdeck.mcp;

import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.core.exception.ForbiddenActionException;
import io.github.duhanguler.dltdeck.core.model.DryRunOutcome;
import io.github.duhanguler.dltdeck.core.model.DryRunTier;
import io.github.duhanguler.dltdeck.core.model.FingerprintCluster;
import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.starter.service.DltDeckControlPlaneService;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/**
 * Fail-closed Human-in-the-Loop (HITL) MCP service surface.
 *
 * <p>Security boundary enforced both by Java API design and {@code archunit-junit6}:
 * <ul>
 *   <li>All calls execute under locked {@link ActorRole#MCP_AGENT} via Java 25 {@link ScopedValue}
 *       while propagating authenticated caller groups for topic-scoped RBAC.</li>
 *   <li>{@link #inspectDltMessage(UUID)} ALWAYS enforces PII redaction ({@code unmaskPii = false}).</li>
 *   <li>{@link #dryRunDltPatch(UUID, String)} ONLY permits Tier-1 side-effect-free validation.</li>
 *   <li>{@link #draftReplayPlan} ALWAYS creates plans in {@code PENDING_APPROVAL} requiring a human {@code APPROVER}.</li>
 *   <li>Zero code path exists to approve, reject, execute, discard, bulk-mutate, send test alerts, or unmask PII.</li>
 * </ul>
 */
public final class DltDeckMcpService {

    private final DltDeckControlPlaneService controlPlane;
    private final List<Pattern> allowedTopicPatterns;
    private final Set<String> configuredGroups;

    public DltDeckMcpService(DltDeckControlPlaneService controlPlane) {
        this(controlPlane, new DltDeckMcpProperties());
    }

    public DltDeckMcpService(DltDeckControlPlaneService controlPlane, DltDeckMcpProperties mcpProperties) {
        this.controlPlane = controlPlane;
        this.allowedTopicPatterns = mcpProperties.getAllowedTopics().stream()
                .filter(p -> p != null && !p.isBlank())
                .map(String::trim)
                .map(Pattern::compile)
                .toList();
        this.configuredGroups = mcpProperties.getGroups().stream()
                .filter(g -> g != null && !g.isBlank())
                .map(String::trim)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    public List<FingerprintCluster> listDltClusters(@Nullable String dltTopic, int limit) {
        return runAsMcp(() -> {
            if (!allowedTopicPatterns.isEmpty()) {
                if (dltTopic == null || dltTopic.isBlank()) {
                    throw new ForbiddenActionException(
                            "MCP_TOPIC_FILTER_REQUIRED",
                            "dltTopic filter is required when dlt.deck.mcp.allowed-topics is configured");
                }
                requireMcpAllowedTopic(dltTopic.trim());
            }
            return controlPlane.listClusters(dltTopic, Math.clamp(limit, 1, 50));
        });
    }

    public DltDeckControlPlaneService.InspectedMessage inspectDltMessage(UUID messageId) {
        // Hard-coded unmaskPii=false: MCP agents can NEVER read raw unmasked PII
        return runAsMcp(() -> {
            DltDeckControlPlaneService.InspectedMessage inspected = controlPlane.inspectMessage(messageId, false);
            requireMcpAllowedTopic(inspected.summary().dltTopic());
            return inspected;
        });
    }

    public DryRunOutcome dryRunDltPatch(UUID messageId, @Nullable String mergePatchJson) {
        // Hard-coded TIER_1_VALIDATE: MCP agents can NEVER trigger Tier-3 canary writes
        return runAsMcp(() -> {
            if (!allowedTopicPatterns.isEmpty()) {
                DltDeckControlPlaneService.InspectedMessage inspected = controlPlane.inspectMessage(messageId, false);
                requireMcpAllowedTopic(inspected.summary().dltTopic());
            }
            return controlPlane.dryRun(messageId, DryRunTier.TIER_1_VALIDATE, null, mergePatchJson);
        });
    }

    public ReplayPlan draftReplayPlan(
            String name,
            @Nullable String dltTopicFilter,
            @Nullable String fingerprintFilter,
            String targetTopic,
            @Nullable String payloadPatchJson,
            int rateLimitPerSec,
            int maxRecords) {
        return runAsMcp(() -> {
            if (!allowedTopicPatterns.isEmpty()) {
                if (dltTopicFilter == null || dltTopicFilter.isBlank()) {
                    throw new ForbiddenActionException(
                            "MCP_TOPIC_FILTER_REQUIRED",
                            "dltTopicFilter is required when dlt.deck.mcp.allowed-topics is configured");
                }
                requireMcpAllowedTopic(dltTopicFilter.trim());
            }
            return controlPlane.draftReplayPlan(new DltDeckControlPlaneService.DraftPlanRequest(
                    name,
                    fingerprintFilter,
                    dltTopicFilter,
                    targetTopic,
                    ReplayOrderingMode.PRESERVE_KEY_ORDER,
                    payloadPatchJson,
                    Math.clamp(rateLimitPerSec, 1, 200),
                    Math.clamp(maxRecords, 1, 1000)));
        });
    }

    private void requireMcpAllowedTopic(String topic) {
        if (allowedTopicPatterns.isEmpty()) {
            return;
        }
        for (Pattern p : allowedTopicPatterns) {
            if (p.matcher(topic).matches()) {
                return;
            }
        }
        throw new ForbiddenActionException(
                "MCP_TOPIC_ACCESS_DENIED", "MCP server policy denies access to topic '" + topic + "'");
    }

    private <T> T runAsMcp(java.util.function.Supplier<T> supplier) {
        String corrId = UUID.randomUUID().toString();
        LinkedHashSet<String> mergedGroups = new LinkedHashSet<>(configuredGroups);
        if (ActorContext.CURRENT.isBound()) {
            ActorContext caller = ActorContext.CURRENT.get();
            if (caller.correlationId() != null) {
                corrId = caller.correlationId();
            }
            mergedGroups.addAll(caller.groups());
        }
        // Identity & role are unconditionally locked to mcp-agent / MCP_AGENT while propagating caller groups
        ActorContext mcpActor = new ActorContext("mcp-agent", ActorRole.MCP_AGENT, corrId, Set.copyOf(mergedGroups));
        return ScopedValue.where(ActorContext.CURRENT, mcpActor).call(supplier::get);
    }
}
