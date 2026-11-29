package io.github.duhanguler.dltdeck.starter.observability;

import io.github.duhanguler.dltdeck.starter.alert.AsyncDeduplicatingAlertDispatcher;
import io.github.duhanguler.dltdeck.starter.kafka.DltBatchIngestionEngine;
import io.github.duhanguler.dltdeck.starter.service.DltDeckControlPlaneService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;

/**
 * Micrometer metrics binder exposing live DLT ingestion lag, error state, backlog composition,
 * oldest unprocessed SLO age, indeterminate alerts, blast-radius circuit trips, and alert dispatch counters
 * for Prometheus &amp; Grafana.
 *
 * <p>All database-backed gauges read through {@link DltDeckControlPlaneService#cachedOverview()} (2s default TTL)
 * so high-frequency Prometheus scrapes never multiply database queries.
 */
public final class DltDeckMetricsBinder implements MeterBinder {

    private final DltBatchIngestionEngine ingestionEngine;
    private final DltDeckControlPlaneService controlPlaneService;
    private final @Nullable AsyncDeduplicatingAlertDispatcher alertDispatcher;

    public DltDeckMetricsBinder(
            DltBatchIngestionEngine ingestionEngine, DltDeckControlPlaneService controlPlaneService) {
        this(ingestionEngine, controlPlaneService, null);
    }

    public DltDeckMetricsBinder(
            DltBatchIngestionEngine ingestionEngine,
            DltDeckControlPlaneService controlPlaneService,
            @Nullable AsyncDeduplicatingAlertDispatcher alertDispatcher) {
        this.ingestionEngine = ingestionEngine;
        this.controlPlaneService = controlPlaneService;
        this.alertDispatcher = alertDispatcher;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder("dlt.deck.ingestion.lag", ingestionEngine, DltBatchIngestionEngine::totalIngestionLag)
                .description("Current total Kafka DLT ingestion lag across assigned partitions")
                .register(registry);
        Gauge.builder("dlt.deck.ingestion.ingested.total", ingestionEngine, DltBatchIngestionEngine::totalIngestedCount)
                .description("Total DLT records ingested by this pod")
                .register(registry);
        Gauge.builder("dlt.deck.ingestion.consecutive_errors", ingestionEngine, DltBatchIngestionEngine::consecutiveErrors)
                .description("Current consecutive ingestion loop error streak (0 when healthy)")
                .register(registry);
        Gauge.builder("dlt.deck.messages.actionable", controlPlaneService, s -> s.cachedOverview().actionableMessages())
                .description("Count of actionable DLT messages in NEW or FAILED_PUBLISH state")
                .register(registry);
        Gauge.builder("dlt.deck.messages.indeterminate", controlPlaneService, s -> s.cachedOverview().indeterminateCount())
                .description("Count of DLT messages in INDETERMINATE state awaiting manual review")
                .register(registry);
        Gauge.builder("dlt.deck.messages.blocked_hol", controlPlaneService, s -> s.cachedOverview().blockedHolCount())
                .description("Count of DLT messages blocked behind a prior failing key record (HoL barrier)")
                .register(registry);
        Gauge.builder("dlt.deck.messages.quarantined", controlPlaneService, s -> s.cachedOverview().quarantinedCount())
                .description("Count of DLT messages quarantined after exceeding max replay hops")
                .register(registry);
        Gauge.builder(
                        "dlt.deck.messages.oldest_unprocessed_age_seconds",
                        controlPlaneService,
                        s -> s.cachedOverview().oldestUnprocessedAgeSeconds())
                .description("Age in seconds of the oldest unprocessed (NEW or FAILED_PUBLISH) DLT message")
                .register(registry);
        Gauge.builder(
                        "dlt.deck.plans.blast_radius_paused",
                        controlPlaneService,
                        s -> s.cachedOverview().pausedBlastRadiusPlans())
                .description("Count of replay plans currently paused by blast-radius circuit breaker")
                .register(registry);

        if (alertDispatcher != null) {
            Counter droppedCounter = Counter.builder("dlt.deck.alerts.dropped")
                    .description("Incident alerts dropped due to bounded async queue saturation")
                    .register(registry);
            alertDispatcher.setMetricsRecorder(new AsyncDeduplicatingAlertDispatcher.MetricsRecorder() {
                @Override
                public void recordDispatched(String channel, String eventType, String outcome) {
                    Counter.builder("dlt.deck.alerts.dispatched")
                            .tag("channel", channel)
                            .tag("type", eventType)
                            .tag("outcome", outcome)
                            .register(registry)
                            .increment();
                }

                @Override
                public void recordDeduplicated(String eventType) {
                    Counter.builder("dlt.deck.alerts.deduplicated")
                            .tag("type", eventType)
                            .register(registry)
                            .increment();
                }

                @Override
                public void recordDropped() {
                    droppedCounter.increment();
                }
            });
        }
    }
}
