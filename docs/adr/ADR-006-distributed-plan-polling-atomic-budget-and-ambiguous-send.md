# ADR-006: Distributed Plan Polling, Atomic SQL Budget Reservation & Ambiguous-Send `INDETERMINATE`

- **Status:** Accepted
- **Date:** 2026-11-29
- **Context:** Multi-pod Kubernetes execution of replay plans under pod crashes, `max_records` limits, Kafka broker timeouts, head-of-line barriers, and rolling schema upgrades (`V001` -> `V002`).

## Decision

1. **Distributed Plan Coordinator Poller (`KeyStripedReplayExecutor`):**
   - Relying solely on the single pod that handled `POST /api/plans/{id}/approve` left `RUNNING` plans stranded if that pod died mid-replay and prevented peer pods from sharing stripes.
   - Every pod now runs a lightweight virtual-thread poller (`dlt.deck.replay.plan-poll-interval`, default `2s`) scanning `RUNNING` and unclaimed `APPROVED` plans. A per-pod `inFlightPlans` `ConcurrentHashMap.newKeySet()` prevents duplicate local workers while `dlt_deck_plan_stripes` (`FOR UPDATE SKIP LOCKED`) ensures at most one pod owns any stripe.
   - Each plan freezes `stripe_count` at draft time (`V002`) so rolling reconfigurations of `dlt.deck.replay.stripe-count` never scramble key-to-stripe ownership mid-flight.

2. **Atomic Multi-Pod `max_records` Budget Reservation in Short TX1:**
   - Checking `plan.totalClaimed() >= plan.maxRecords()` in memory before claiming permitted up to `N * maxConcurrentStripes` overshoot across pods.
   - `claimForReplayWithBudget` now executes `UPDATE dlt_deck_replay_plans SET total_claimed = total_claimed + 1 WHERE id = :planId AND status = 'RUNNING' AND total_claimed < max_records` inside the same short TX1 as the message `CLAIMED` update. If the message row cannot be claimed, TX1 rolls back and restores the budget slot automatically.

3. **Ambiguous Kafka Send Classification (`KafkaPublishErrorClassifier`):**
   - A `TimeoutException`, `InterruptedException`, `NetworkException`, or `DisconnectException` from `KafkaTemplate.send(...).get(publishTimeout)` does **not** prove the broker rejected the record — the write may have committed right as the TCP connection dropped.
   - Pre-commit definite rejections (`SerializationException`, `RecordTooLargeException`, `InvalidTopicException`, `TopicAuthorizationException`, `UnknownTopicOrPartitionException`, `ValidationDomainException`) transition to `FAILED_PUBLISH` with `last_error_reason` persisted.
   - Ambiguous network/timeout failures and TX2 `markPublished` failures transition fail-closed to `INDETERMINATE` (never silently double-replayed), trigger the per-key HoL barrier, and increment `total_indeterminate`.

4. **SQL-Level Per-Key HoL Guard & Atomic Lease Sweep:**
   - `findEligibleForStripe` enforces `NOT EXISTS` in SQL for any earlier `INDETERMINATE`, `FAILED_PUBLISH`, or `CLAIMED` message sharing `(dlt_topic, key_fingerprint)` when `PRESERVE_KEY_ORDER` is active, protecting newly arrived events for an already-broken key.
   - PostgreSQL expired-lease sweeping executes as a single atomic `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED LIMIT :limit) RETURNING *` statement so multiple pods never double-sweep or duplicate audit entries.

5. **Zero-Downtime Rolling Upgrade (`V002__v020_operational_state.sql`):**
   - `V001__initial_schema.sql` remains bit-for-bit unmodified. All `V002` columns are strictly additive with defaults (`stripe_count DEFAULT 8`, nullable `target_message_id`, `key_fingerprint_filter`, `last_error_reason`).
   - `MakerCheckerPolicy.computePlanSpecHash(...)` omits `targetMessageId` and `keyFingerprintFilter` from the canonical input whenever both are null, preserving bit-exact `v0.1.0` hashes during rolling upgrades.
