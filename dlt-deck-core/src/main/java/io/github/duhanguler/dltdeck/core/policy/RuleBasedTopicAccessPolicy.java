package io.github.duhanguler.dltdeck.core.policy;

import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.core.spi.TopicAccessPolicy;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.jspecify.annotations.Nullable;

/**
 * Fail-closed rule-based {@link TopicAccessPolicy} mapping actor groups to regex-matched DLT &amp; replay target topics.
 *
 * <p>Security properties:
 * <ul>
 *   <li>Default-deny: if no rule matches an actor's groups and requested permission, access is refused.</li>
 *   <li>{@link ActorRole#SYSTEM} and explicitly configured {@code bypassGroups} receive full administrative access.</li>
 *   <li>ReDoS-hardened: rejects overly long (&gt;256 chars) or catastrophically nested quantifier regexes at construction time.</li>
 * </ul>
 */
public final class RuleBasedTopicAccessPolicy implements TopicAccessPolicy {

    public static final int MAX_PATTERN_LENGTH = 256;

    // Detects nested quantifiers such as (a+)+, (.*)*, ([a-z]+){2,} that can trigger catastrophic backtracking
    private static final Pattern NESTED_QUANTIFIER_GUARD =
            Pattern.compile("\\([^()]*[+*][^()]*\\)[+*?{]|\\([^()]*\\{[0-9,]+}[^()]*\\)[+*?{]");

    private final Set<String> bypassGroups;
    private final List<CompiledRule> compiledRules;

    public RuleBasedTopicAccessPolicy(Set<String> bypassGroups, List<TopicAccessRule> rules) {
        Objects.requireNonNull(bypassGroups, "bypassGroups must not be null");
        Objects.requireNonNull(rules, "rules must not be null");
        this.bypassGroups = Set.copyOf(bypassGroups);
        this.compiledRules = rules.stream().map(CompiledRule::compile).toList();
    }

    @Override
    public boolean isRestricted() {
        return true;
    }

    @Override
    public boolean isAllowed(ActorContext actor, String topic, TopicPermission permission) {
        Objects.requireNonNull(actor, "actor must not be null");
        Objects.requireNonNull(permission, "permission must not be null");
        if (topic == null || topic.isBlank()) {
            return false;
        }
        if (actor.role() == ActorRole.SYSTEM) {
            return true;
        }
        if (!bypassGroups.isEmpty() && intersects(actor.groups(), bypassGroups)) {
            return true;
        }
        if (actor.groups().isEmpty()) {
            return false;
        }
        for (CompiledRule rule : compiledRules) {
            if (!rule.permissions().contains(permission)) {
                continue;
            }
            if (!intersects(actor.groups(), rule.allowedGroups())) {
                continue;
            }
            if (permission == TopicPermission.REPLAY_TARGET) {
                Pattern targetPat = rule.targetTopicPattern() != null ? rule.targetTopicPattern() : rule.topicPattern();
                if (targetPat.matcher(topic).matches()) {
                    return true;
                }
            } else if (rule.topicPattern().matcher(topic).matches()) {
                return true;
            }
        }
        return false;
    }

    public List<TopicAccessRule> rules() {
        return compiledRules.stream().map(CompiledRule::source).toList();
    }

    public Set<String> bypassGroups() {
        return bypassGroups;
    }

    private static boolean intersects(Set<String> left, Set<String> right) {
        for (String item : left) {
            if (right.contains(item)) {
                return true;
            }
        }
        return false;
    }

    static Pattern compileSafePattern(String regex, String label) {
        if (regex == null || regex.isBlank()) {
            throw new IllegalArgumentException(label + " must not be blank");
        }
        if (regex.length() > MAX_PATTERN_LENGTH) {
            throw new IllegalArgumentException(
                    label + " exceeds max safe length of " + MAX_PATTERN_LENGTH + " characters");
        }
        if (NESTED_QUANTIFIER_GUARD.matcher(regex).find()) {
            throw new IllegalArgumentException(
                    label + " rejected by ReDoS guard (nested quantifiers): " + regex);
        }
        try {
            return Pattern.compile(regex);
        } catch (PatternSyntaxException ex) {
            throw new IllegalArgumentException("Invalid regex in " + label + ": " + ex.getMessage(), ex);
        }
    }

    public record TopicAccessRule(
            String name,
            String topicPattern,
            @Nullable String targetTopicPattern,
            Set<String> allowedGroups,
            Set<TopicPermission> permissions) {

        public TopicAccessRule {
            Objects.requireNonNull(name, "rule name must not be null");
            Objects.requireNonNull(topicPattern, "topicPattern must not be null");
            Objects.requireNonNull(allowedGroups, "allowedGroups must not be null");
            Objects.requireNonNull(permissions, "permissions must not be null");
            allowedGroups = Set.copyOf(allowedGroups);
            permissions = permissions.isEmpty() ? Set.of() : Set.copyOf(EnumSet.copyOf(permissions));
        }
    }

    private record CompiledRule(
            TopicAccessRule source,
            Pattern topicPattern,
            @Nullable Pattern targetTopicPattern,
            Set<String> allowedGroups,
            Set<TopicPermission> permissions) {

        static CompiledRule compile(TopicAccessRule rule) {
            Pattern topicPat = compileSafePattern(rule.topicPattern(), "topicPattern(" + rule.name() + ")");
            Pattern targetPat = rule.targetTopicPattern() == null || rule.targetTopicPattern().isBlank()
                    ? null
                    : compileSafePattern(rule.targetTopicPattern(), "targetTopicPattern(" + rule.name() + ")");
            return new CompiledRule(rule, topicPat, targetPat, rule.allowedGroups(), rule.permissions());
        }
    }
}
