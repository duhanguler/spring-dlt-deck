package io.github.duhanguler.dltdeck.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.core.model.AuditEntry;
import io.github.duhanguler.dltdeck.core.model.DltAlertEvent;
import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult;
import io.github.duhanguler.dltdeck.core.policy.MakerCheckerPolicy;
import io.github.duhanguler.dltdeck.core.policy.RuleBasedTopicAccessPolicy;
import io.github.duhanguler.dltdeck.core.policy.RuleBasedTopicAccessPolicy.TopicAccessRule;
import io.github.duhanguler.dltdeck.core.spi.DltDeckAlertNotifier;
import io.github.duhanguler.dltdeck.core.spi.SchemaRegistryInspector;
import io.github.duhanguler.dltdeck.core.spi.TopicAccessPolicy;
import io.github.duhanguler.dltdeck.core.spi.TopicAccessPolicy.TopicPermission;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class CoreV030DomainTest {

    @Test
    void actorContextNormalizesAndValidatesGroups() {
        ActorContext legacy = new ActorContext("alice", ActorRole.OPERATOR, "corr-1");
        assertThat(legacy.groups()).isEmpty();

        Set<String> raw = new LinkedHashSet<>();
        raw.add("  team-orders ");
        raw.add("");
        raw.add("team-orders");
        raw.add("sre");
        ActorContext withGroups = new ActorContext("bob", ActorRole.APPROVER, null, raw);
        assertThat(withGroups.groups()).containsExactlyInAnyOrder("team-orders", "sre");

        Set<String> tooMany = new LinkedHashSet<>();
        for (int i = 0; i <= ActorContext.MAX_GROUPS; i++) {
            tooMany.add("g-" + i);
        }
        assertThatThrownBy(() -> new ActorContext("bob", ActorRole.VIEWER, null, tooMany))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at most");

        assertThatThrownBy(() -> new ActorContext("bob", ActorRole.VIEWER, null, Set.of("x".repeat(129))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("128");
    }

    @Test
    void ruleBasedTopicAccessPolicyEnforcesFailClosedPermissionsAndRedosGuard() {
        TopicAccessRule ordersRule = new TopicAccessRule(
                "orders-team",
                "^orders\\..*\\.dlt$",
                "^orders\\..*$",
                Set.of("team-orders"),
                Set.of(
                        TopicPermission.READ,
                        TopicPermission.OPERATE,
                        TopicPermission.APPROVE,
                        TopicPermission.REPLAY_TARGET));
        TopicAccessRule paymentsReadRule = new TopicAccessRule(
                "payments-read",
                "^payments\\..*\\.dlt$",
                null,
                Set.of("team-payments"),
                Set.of(TopicPermission.READ, TopicPermission.UNMASK_PII));

        RuleBasedTopicAccessPolicy policy =
                new RuleBasedTopicAccessPolicy(Set.of("platform-admins"), List.of(ordersRule, paymentsReadRule));

        assertThat(policy.isRestricted()).isTrue();
        assertThat(policy.bypassGroups()).containsExactly("platform-admins");
        assertThat(policy.rules()).hasSize(2);

        ActorContext ordersOp = new ActorContext("alice", ActorRole.OPERATOR, null, Set.of("team-orders"));
        ActorContext paymentsViewer = new ActorContext("bob", ActorRole.VIEWER, null, Set.of("team-payments"));
        ActorContext noGroups = new ActorContext("charlie", ActorRole.APPROVER, null, Set.of());
        ActorContext admin = new ActorContext("admin", ActorRole.APPROVER, null, Set.of("platform-admins"));

        assertThat(policy.isAllowed(ordersOp, "orders.created.dlt", TopicPermission.READ)).isTrue();
        assertThat(policy.isAllowed(ordersOp, "orders.created.dlt", TopicPermission.OPERATE)).isTrue();
        assertThat(policy.isAllowed(ordersOp, "orders.created", TopicPermission.REPLAY_TARGET)).isTrue();
        assertThat(policy.isAllowed(ordersOp, "orders.created.dlt", TopicPermission.UNMASK_PII)).isFalse();
        assertThat(policy.isAllowed(ordersOp, "payments.settled.dlt", TopicPermission.READ)).isFalse();
        assertThat(policy.isAllowed(ordersOp, "payments.settled", TopicPermission.REPLAY_TARGET)).isFalse();
        assertThat(policy.isAllowed(ordersOp, "", TopicPermission.READ)).isFalse();

        assertThat(policy.isAllowed(paymentsViewer, "payments.settled.dlt", TopicPermission.READ)).isTrue();
        assertThat(policy.isAllowed(paymentsViewer, "payments.settled.dlt", TopicPermission.UNMASK_PII)).isTrue();
        assertThat(policy.isAllowed(paymentsViewer, "payments.settled.dlt", TopicPermission.OPERATE)).isFalse();
        assertThat(policy.isAllowed(paymentsViewer, "payments.settled.dlt", TopicPermission.REPLAY_TARGET)).isFalse();

        // Fail-closed when actor has no groups
        assertThat(policy.isAllowed(noGroups, "orders.created.dlt", TopicPermission.READ)).isFalse();
        // SYSTEM & bypassGroups allowed everywhere
        assertThat(policy.isAllowed(ActorContext.SYSTEM_ACTOR, "payments.settled.dlt", TopicPermission.APPROVE)).isTrue();
        assertThat(policy.isAllowed(admin, "payments.settled.dlt", TopicPermission.APPROVE)).isTrue();

        assertThat(policy.filterReadableTopics(
                        ordersOp, List.of("orders.created.dlt", "payments.settled.dlt", "orders.cancelled.dlt")))
                .containsExactlyInAnyOrder("orders.created.dlt", "orders.cancelled.dlt");

        // ALLOW_ALL unrestricted behavior
        assertThat(TopicAccessPolicy.ALLOW_ALL.isRestricted()).isFalse();
        assertThat(TopicAccessPolicy.ALLOW_ALL.isAllowed(noGroups, "any.dlt", TopicPermission.UNMASK_PII)).isTrue();
        assertThat(TopicAccessPolicy.ALLOW_ALL.filterReadableTopics(noGroups, List.of("a.dlt", "b.dlt")))
                .containsExactlyInAnyOrder("a.dlt", "b.dlt");

        // ReDoS & pattern validation guards
        assertThatThrownBy(() -> new RuleBasedTopicAccessPolicy(
                        Set.of(),
                        List.of(new TopicAccessRule(
                                "evil-redos", "(a+)+$", null, Set.of("g"), Set.of(TopicPermission.READ)))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ReDoS");

        assertThatThrownBy(() -> new RuleBasedTopicAccessPolicy(
                        Set.of(),
                        List.of(new TopicAccessRule(
                                "too-long", "a".repeat(257), null, Set.of("g"), Set.of(TopicPermission.READ)))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max safe length");

        assertThatThrownBy(() -> new RuleBasedTopicAccessPolicy(
                        Set.of(),
                        List.of(new TopicAccessRule(
                                "bad-syntax", "[unclosed", null, Set.of("g"), Set.of(TopicPermission.READ)))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid regex");
    }

    @Test
    void makerCheckerPolicyPreservesV010V020HashAndHashesCanaryConfigWhenEnabled() {
        MakerCheckerPolicy policy = new MakerCheckerPolicy();
        String v010Hash = policy.computePlanSpecHash(
                "Plan", "fp-1", "orders.dlt", "orders", ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 100, 50, 20);
        String v030ZeroCanary = policy.computePlanSpecHash(
                "Plan",
                "fp-1",
                "orders.dlt",
                "orders",
                ReplayOrderingMode.PRESERVE_KEY_ORDER,
                null,
                100,
                50,
                20,
                null,
                null,
                0,
                0,
                0);
        assertThat(v030ZeroCanary).isEqualTo(v010Hash);

        String v030WithCanary = policy.computePlanSpecHash(
                "Plan",
                "fp-1",
                "orders.dlt",
                "orders",
                ReplayOrderingMode.PRESERVE_KEY_ORDER,
                null,
                100,
                50,
                20,
                null,
                null,
                5,
                30,
                0);
        assertThat(v030WithCanary).isNotEqualTo(v010Hash);

        ReplayPlan canaryPlan = new ReplayPlan(
                UUID.randomUUID(),
                "Plan",
                "fp-1",
                "orders.dlt",
                "orders",
                ReplayOrderingMode.PRESERVE_KEY_ORDER,
                null,
                100,
                50,
                20,
                v030WithCanary,
                ReplayPlanStatus.CANARY_RUNNING,
                true,
                "maker",
                "checker",
                null,
                0,
                0,
                0,
                0,
                0,
                0,
                Instant.now(),
                Instant.now(),
                null,
                8,
                null,
                null,
                5,
                30,
                0,
                null,
                0,
                5,
                false);
        assertThat(canaryPlan.hasCanaryStage()).isTrue();
        assertThat(canaryPlan.effectiveCanaryTargetClaimed()).isEqualTo(5);
        policy.verifyExecutionIntegrity(canaryPlan);

        assertThat(ReplayPlanStatus.CANARY_RUNNING.isExecutable()).isTrue();
        assertThat(ReplayPlanStatus.CANARY_RUNNING.isCanaryActive()).isTrue();
        assertThat(ReplayPlanStatus.CANARY_RUNNING.isPausable()).isTrue();
        assertThat(ReplayPlanStatus.CANARY_SOAKING.isCanaryActive()).isTrue();
        assertThat(ReplayPlanStatus.CANARY_SOAKING.isExecutable()).isFalse();
        assertThat(ReplayPlanStatus.CANARY_SOAKING.isPausable()).isTrue();
        assertThat(ReplayPlanStatus.CANARY_SOAKING.isCancellable()).isTrue();
    }

    @Test
    void alertEventSchemaInspectionAndAuditEntryContractsWorkCleanly() {
        DltAlertEvent ev = new DltAlertEvent(
                UUID.randomUUID(),
                DltAlertEvent.AlertType.PLAN_CANARY_FAILED,
                DltAlertEvent.AlertSeverity.CRITICAL,
                "canary:plan-1",
                "Canary failed",
                "Re-DLT detected during soak window",
                "orders.dlt",
                UUID.randomUUID(),
                Map.of("reDlt", "1"),
                Instant.now());
        assertThat(ev.severity().isAtLeast(DltAlertEvent.AlertSeverity.WARN)).isTrue();
        assertThat(DltAlertEvent.AlertSeverity.INFO.isAtLeast(DltAlertEvent.AlertSeverity.WARN)).isFalse();
        DltDeckAlertNotifier.NO_OP.notify(ev);

        assertThatThrownBy(() -> new DltAlertEvent(
                        UUID.randomUUID(),
                        DltAlertEvent.AlertType.TEST_ALERT,
                        DltAlertEvent.AlertSeverity.INFO,
                        " ",
                        "t",
                        "s",
                        null,
                        null,
                        Map.of(),
                        Instant.now()))
                .isInstanceOf(IllegalArgumentException.class);

        SchemaInspectionResult sr = new SchemaInspectionResult(
                SchemaInspectionResult.RegistryType.CONFLUENT,
                SchemaInspectionResult.SchemaType.AVRO,
                42L,
                "orders-value",
                2,
                45L,
                4,
                true,
                true,
                List.of("READER_FIELD_MISSING_DEFAULT_VALUE at /fields/currency"),
                "{\"id\":1}",
                null);
        assertThat(sr.breakingDrift()).isTrue();
        assertThat(SchemaRegistryInspector.NO_OP.inspect(new byte[0], Map.of(), "orders")).isEmpty();
        assertThat(SchemaRegistryInspector.NO_OP.validateForTarget(new byte[0], Map.of(), "orders")).isEmpty();

        AuditEntry legacyAudit = new AuditEntry(
                1L, UUID.randomUUID(), "alice", "OPERATOR", "DRAFT", "REPLAY_PLAN", "p1", null, "{}", "0", "1", Instant.now());
        assertThat(legacyAudit.dltTopic()).isNull();
    }
}
