package io.github.duhanguler.dltdeck.core.model;

public enum ReplayPlanStatus {
    DRAFT,
    PENDING_APPROVAL,
    APPROVED,
    CANARY_RUNNING,
    CANARY_SOAKING,
    RUNNING,
    PAUSED,
    PAUSED_BLAST_RADIUS,
    COMPLETED,
    COMPLETED_WITH_FAILURES,
    REJECTED,
    CANCELLED;

    public boolean isExecutable() {
        return this == APPROVED || this == CANARY_RUNNING || this == RUNNING;
    }

    public boolean isCanaryActive() {
        return this == CANARY_RUNNING || this == CANARY_SOAKING;
    }

    public boolean isPausable() {
        return this == CANARY_RUNNING || this == CANARY_SOAKING || this == RUNNING;
    }

    public boolean isResumable() {
        return this == PAUSED || this == PAUSED_BLAST_RADIUS;
    }

    public boolean isCancellable() {
        return this == PENDING_APPROVAL
                || this == APPROVED
                || this == CANARY_RUNNING
                || this == CANARY_SOAKING
                || this == RUNNING
                || this == PAUSED
                || this == PAUSED_BLAST_RADIUS;
    }

    public boolean isTerminal() {
        return this == COMPLETED || this == COMPLETED_WITH_FAILURES || this == REJECTED || this == CANCELLED;
    }
}
