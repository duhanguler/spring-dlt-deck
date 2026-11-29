package io.github.duhanguler.dltdeck.starter.web;

import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.starter.service.DltDeckControlPlaneService;
import java.io.IOException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.web.servlet.function.ServerResponse;
import tools.jackson.databind.json.JsonMapper;

/**
 * Persistent, bounded virtual-thread Server-Sent Events (SSE) broadcaster for live workbench updates.
 *
 * <p>Guarantees:
 * <ul>
 *   <li>Hard fail-closed client limit ({@code dlt.deck.ui.max-sse-clients}, default 64).</li>
 *   <li>Zero database load when no browser clients are connected.</li>
 *   <li>Coalesced async push on control-plane mutations, ingestion batches, and replay plan progress.</li>
 *   <li>Clean stream completion on {@link SmartLifecycle#stop()} so servlet containers shut down without hanging.</li>
 * </ul>
 */
public final class DltDeckSseBroadcaster implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(DltDeckSseBroadcaster.class);
    private static final Duration STREAM_TIMEOUT = Duration.ofMinutes(30);

    private final DltDeckControlPlaneService controlPlaneService;
    private final DltDeckProperties properties;
    private final JsonMapper privateJsonMapper;

    private final Set<ClientSession> sessions = ConcurrentHashMap.newKeySet();
    private final AtomicInteger reservedSlots = new AtomicInteger(0);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean pushPending = new AtomicBoolean(false);
    private final ExecutorService pushExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService heartbeatScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> Thread.ofVirtual().name("dlt-deck-sse-heartbeat").unstarted(r));

    public DltDeckSseBroadcaster(
            DltDeckControlPlaneService controlPlaneService,
            DltDeckProperties properties,
            JsonMapper privateJsonMapper) {
        this.controlPlaneService = controlPlaneService;
        this.properties = properties;
        this.privateJsonMapper = privateJsonMapper;
    }

    /**
     * Attempts to reserve a client slot before opening an async SSE response.
     *
     * @return {@code true} if a slot was reserved (must be followed by {@link #openStream()}),
     *         {@code false} when capacity is exhausted.
     */
    public boolean tryReserveSlot() {
        int maxClients = Math.max(1, properties.getUi().getMaxSseClients());
        while (true) {
            int current = reservedSlots.get();
            if (current >= maxClients) {
                return false;
            }
            if (reservedSlots.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    /**
     * Opens a persistent SSE stream for a previously reserved slot.
     */
    public ServerResponse openStream() {
        return ServerResponse.sse(
                sse -> {
                    ClientSession session = new ClientSession(sse);
                    sessions.add(session);
                    sse.onComplete(() -> closeSession(session, false));
                    sse.onTimeout(() -> closeSession(session, true));
                    sse.onError(ex -> closeSession(session, false));

                    try {
                        sendCurrentPayload(session);
                    } catch (Exception ex) {
                        closeSession(session, false);
                        try {
                            sse.error(ex);
                        } catch (RuntimeException ignored) {
                            // Stream already closed by container
                        }
                    }
                },
                STREAM_TIMEOUT);
    }

    /**
     * Triggers an asynchronous coalesced overview/refresh push to all active browser clients.
     */
    public void notifyStateChanged() {
        if (sessions.isEmpty()) {
            return;
        }
        if (pushPending.compareAndSet(false, true)) {
            var _ = pushExecutor.submit(() -> {
                try {
                    pushPending.set(false);
                    broadcastOverviewNow();
                } catch (RuntimeException ex) {
                    log.debug("SSE state push skipped: {}", ex.getMessage());
                }
            });
        }
    }

    /**
     * Immediately pushes a fresh overview snapshot (or lightweight refresh event when Topic RBAC is active)
     * to every active SSE client.
     */
    public void broadcastOverviewNow() {
        if (sessions.isEmpty()) {
            return;
        }
        boolean refreshOnly = controlPlaneService.isTopicRbacRestricted();
        String eventName = refreshOnly ? "refresh" : "overview";
        String payload;
        try {
            payload = refreshOnly
                    ? "{\"event\":\"refresh\",\"at\":\"" + java.time.Instant.now() + "\"}"
                    : privateJsonMapper.writeValueAsString(controlPlaneService.cachedOverview());
        } catch (Exception ex) {
            log.debug("Failed to serialize SSE payload: {}", ex.getMessage());
            return;
        }
        for (ClientSession session : sessions) {
            if (!session.sendEvent(eventName, payload)) {
                closeSession(session, false);
            }
        }
    }

    private void sendCurrentPayload(ClientSession session) throws Exception {
        boolean refreshOnly = controlPlaneService.isTopicRbacRestricted();
        String eventName = refreshOnly ? "refresh" : "overview";
        String payload = refreshOnly
                ? "{\"event\":\"refresh\",\"at\":\"" + java.time.Instant.now() + "\"}"
                : privateJsonMapper.writeValueAsString(controlPlaneService.cachedOverview());
        session.sendEvent(eventName, payload);
    }

    public int activeClientCount() {
        return sessions.size();
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        long intervalMs = Math.max(1000L, properties.getUi().getSseHeartbeatInterval().toMillis());
        var _ = heartbeatScheduler.scheduleWithFixedDelay(
                this::heartbeatSafely, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        heartbeatScheduler.shutdownNow();
        for (ClientSession session : sessions) {
            closeSession(session, true);
        }
        pushExecutor.shutdown();
        try {
            if (!pushExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                pushExecutor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            pushExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 50;
    }

    private void heartbeatSafely() {
        if (sessions.isEmpty()) {
            return;
        }
        broadcastOverviewNow();
    }

    private void closeSession(ClientSession session, boolean completeBuilder) {
        if (session.markClosed()) {
            sessions.remove(session);
            reservedSlots.updateAndGet(v -> Math.max(0, v - 1));
            if (completeBuilder) {
                session.completeSafely();
            }
        }
    }

    private static final class ClientSession {
        private final ServerResponse.SseBuilder builder;
        private final ReentrantLock lock = new ReentrantLock();
        private final AtomicBoolean closed = new AtomicBoolean(false);

        private ClientSession(ServerResponse.SseBuilder builder) {
            this.builder = builder;
        }

        private boolean sendEvent(String eventName, String jsonPayload) {
            if (closed.get()) {
                return false;
            }
            lock.lock();
            try {
                if (closed.get()) {
                    return false;
                }
                builder.event(eventName).data(jsonPayload);
                return true;
            } catch (IOException | IllegalStateException ex) {
                return false;
            } finally {
                lock.unlock();
            }
        }

        private boolean markClosed() {
            return closed.compareAndSet(false, true);
        }

        private void completeSafely() {
            lock.lock();
            try {
                builder.complete();
            } catch (RuntimeException ignored) {
                // Already completed or client disconnected
            } finally {
                lock.unlock();
            }
        }
    }
}
