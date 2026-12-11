# ADR-0005: PERSISTED Lifecycle — No Status Tracking After Dispatch, Observability via Metrics

- **Status:** Accepted (implemented in 2.0.0)
- **Date:** 2026-12-09
- **Author:** project maintainer (design review)
- **Relates to:**
  - ADR-0004 (two-domain event retry);
  - `docs/plans/api-ergonomics-fixes-plan-2026-12-08.md` (P9 decision, P10 publish-failure metric);
  - DEF-8 review follow-up (`STORED` status / `FAILED`-for-PERSISTED proposals).
- **Tags:** lifecycle, persisted, status-model, observability, metrics, event-store

## Context

The `PERSISTED` lifecycle means «сохранили и не управляем»: the event row is written once
(`UNDEFINED`), and the framework does not track the dispatch outcome through acks. During
the 2.0.0 review, two proposals tried to make the dispatch outcome *visible in the status*:

1. **`STORED` status (DEF-8 follow-up)** — move `UNDEFINED → STORED` after a successful
   dispatch. Problem: partial success becomes ambiguous — `STORED` would mean «not an
   all-failure», while the `MANAGED` lifecycle treats a partial delivery as `FAILED`. One
   word, two meanings across lifecycles; every status consumer (cleanup, dashboards,
   migrations) must interpret it per-lifecycle.
2. **`FAILED`-for-PERSISTED (DEF-8)** — write the failure outcome into the status. Problem:
   it contradicts the «persisted and unmanaged» contract: nothing retries a failed PERSISTED
   event automatically, so a `FAILED` status is a dead end — no action keys off it, it only
   pollutes the status model and the cleanup rules.

Both proposals overload the status as an observability mechanism. The status model is a
*state machine* (what should happen with the event next), not a *telemetry channel* (what
happened to it in the past).

## Decision

1. **`PERSISTED` = `UNDEFINED` for the whole lifecycle.** The event is persisted once,
   dispatched best-effort, and its status never changes after dispatch. `STORED` is not
   introduced; the `FAILED`-for-PERSISTED transition is rejected (DEF-8 reverted).
2. **Guaranteed outcomes belong to `MANAGED`.** Delivery tracking, retries and acks are the
   `MANAGED` lifecycle's job (NEW → PUBLISHED/ACCEPTED → HANDLED/DEAD/FAILED with durable
   retry). `PERSISTED` stays fire-and-forget.
3. **Observability of PERSISTED losses lives in metrics/logs, not in statuses.** Every
   failed publish attempt (PERSISTED and MANAGED, including partial and retry publications)
   is reported exactly once to a core `PublishFailureListener` hook and counted by the
   `eventflow.publish.failures` Micrometer counter in the Spring auto-configuration (tags:
   `lifecycle`, `reason`, `service`, `retry` — no unbounded tags such as eventId,
   destination or event.type by default).
4. **Manual retry (`markForRetry(UNDEFINED)`) remains** as an explicit operator override
   (replay; duplicate deliveries are possible and expected).

## Consequences

- The status model stays small and unambiguous: `UNDEFINED` is the single PERSISTED terminal
  status; cleanup and status consumers never branch on the lifecycle.
- No migration is required: `STORED` (`'S'`) never shipped — there are no legacy rows to
  reconcile.
- PERSISTED observability becomes a metrics concern; without a metrics backend, failures are
  visible in logs only (as before 2.0.0).
- The `PublishFailureListener` hook is invoked exactly once per failed attempt; a throwing
  listener is logged and swallowed — observability never breaks the lifecycle flow.