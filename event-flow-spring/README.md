# Event Flow Spring

**Event Flow** with Spring Framework support. This module provides **automatic configuration** via YAML, eliminating boilerplate setup code.

**What it gives you:**
- Zero-config `EventPublisher` and `EventDispatcher` beans
- YAML-based transport and channel configuration
- Transactional publishing (events sent only after DB commit)
- Automatic listener discovery (`@EventListener` scanning)
- Pluggable transport factories (LocalQueue, Kafka, custom)

## Quick Start

### 1. Add Dependency

```xml
<dependency>
    <groupId>io.github.vovten</groupId>
    <artifactId>event-flow-spring</artifactId>
    <version>2.0.0</version>
</dependency>
```

### 2. Configure (Required: enable and configure components)

```yaml
event-flow:
  enabled: true
  dispatcher.listener-packages: com.example.listener
  publisher:
    enabled: true
    channels:
      - name: internal
        transports:
          - name: local-queue
            capacity: 1000
    transactional: true
    retry:
      enabled: true
      max-attempts: 3
  dispatcher:
    enabled: true
    transports:
      - name: local-queue
        capacity: 1000
```

> **Note:** All components are disabled by default. You must explicitly enable `event-flow`, `publisher`, and `dispatcher` in your configuration.

### 3. Create Event Listeners

```java
@Component
public class OrderEventListener {

    @EventListener
    public void handle(OrderCreatedEvent event) {
        // Handle event
    }
}
```

### 4. Publish Events

```java
@Autowired
private EventPublisher eventPublisher;

public void createOrder() {
    eventPublisher.publish(new OrderCreatedEvent(...));
}
```

---

## Configuration Reference

### Default Configuration File

See [`event-flow.yml`](src/main/resources/event-flow.yml) for all available options with defaults and examples.

### Properties

| Property | Default | Description                                                          |
| -------- | ------- | -------------------------------------------------------------------- |
| `event-f | `false` | Enable/disa ble all auto-config uration                              |
| low.enab |         |                                                                      |
| led`     |         |                                                                      |
| `event-f | `""`    | **Required! ** Packagesto scan for listeners                         |
| low.disp |         |                                                                      |
| atcher.l |         |                                                                      |
| istener- |         |                                                                      |
| packages |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `false` | Enable/disa ble publisher                                            |
| low.publ |         |                                                                      |
| isher.en |         |                                                                      |
| abled`   |         |                                                                      |
| `event-f | `false` | Enable/disa ble dispatcher                                           |
| low.disp |         |                                                                      |
| atcher.e |         |                                                                      |
| nabled`  |         |                                                                      |
| `event-f | `true`  | Defer publishing until after transaction commit                      |
| low.publ |         |                                                                      |
| isher.tr |         |                                                                      |
| ansactio |         |                                                                      |
| nal`     |         |                                                                      |
| `event-f | `warn`  | Startup validation that every channel declared by known event types  |
| low.publ |         | has a configured channel bean: `off` / `warn` / `fail`               |
| isher.ch |         |                                                                      |
| annel-va |         |                                                                      |
| lidation |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `true`  | For `transactio nal + lifec ycle` : persist lifecycle intent in      |
| low.publ |         | business TX, dispatch after commit (outbox mode)                     |
| isher.ou |         |                                                                      |
| tbox-ena |         |                                                                      |
| bled`    |         |                                                                      |
| `event-f | `immedi | Outbox delivery strategy: `immediate` (dispatch after commit via     |
| low.publ |  ate`   | transaction callback) or `polling` (persist in business TX only; the |
| isher.ou |         | relay delivers committed rows — no transaction adapter needed).      |
| tbox-mod |         | `polling` requires `lifecycle. enabled` + `retry.deli very.enabled`  |
| e`       |         | (fail-fast) , ignores `transactio nal` , and completes publish       |
|          |         | futures at persist time — before commit                              |
| `event-f | `32`    | Max concurrent blocking publisherDB tasks (lifecycle store updates + |
| low.publ |         | after-commit transaction al/outbox dispatch). Keep closeto the JDBC  |
| isher.db |         | pool size; read onceat startup                                       |
| -executo |         |                                                                      |
| r.parall |         |                                                                      |
| elism`   |         |                                                                      |
| `event-f | `false` | Enable retry on publish failure                                      |
| low.publ |         |                                                                      |
| isher.re |         |                                                                      |
| try.enab |         |                                                                      |
| led`     |         |                                                                      |
| `event-f | `3`     | Maximum retry attempts                                               |
| low.publ |         |                                                                      |
| isher.re |         |                                                                      |
| try.max- |         |                                                                      |
| attempts |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `100ms` | Initial delay between retries                                        |
| low.publ |         |                                                                      |
| isher.re |         |                                                                      |
| try.init |         |                                                                      |
| ial-dela |         |                                                                      |
| y`       |         |                                                                      |
| `event-f | `2.0`   | Exponential backoff multiplier                                       |
| low.publ |         |                                                                      |
| isher.re |         |                                                                      |
| try.mult |         |                                                                      |
| iplier`  |         |                                                                      |
| `event-f | `0.15`  | Jitter fraction in `[0, 1]` applied to the publish retry delay       |
| low.publ |         |                                                                      |
| isher.re |         |                                                                      |
| try.jitt |         |                                                                      |
| er`      |         |                                                                      |
| `event-f | `60s`   | Watchdog timeout for stale `NEW` events (crash window after commit)  |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| retry.ne |         |                                                                      |
| w-event- |         |                                                                      |
| timeout` |         |                                                                      |
| `event-f | `3`     | Transient unreadable-payload attempts before the event is            |
| low.publ |         | dead-lettered                                                        |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| retry.pa |         |                                                                      |
| yload-re |         |                                                                      |
| try-thre |         |                                                                      |
| shold`   |         |                                                                      |
| `event-f | `event_ | Durable retry table shared by the delivery and processing domains    |
| low.publ |  retry` |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| retry.ta |         |                                                                      |
| ble-name |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `auto`  | `auto` uses atomic insert-or-i gnore when supported (PostgreSQL ; H2 |
| low.publ |         | `MODE=Postg reSQL` ); `select-fir st` forces the legacy find-first   |
| isher.li |         | path                                                                 |
| fecycle. |         |                                                                      |
| store.in |         |                                                                      |
| sert-str |         |                                                                      |
| ategy`   |         |                                                                      |
| `event-f | `true`  | Coalesce `SuccessAck ` /`AcceptedA ck` transitions and the           |
| low.publ |         | post-publish `UPDATE PUB LISHED` into one transaction and JDBC       |
| isher.li |         | batch. Only active for JDBC stores with reliable batch update counts |
| fecycle. |         | (MySQL stays per-item)                                               |
| ack-db-b |         |                                                                      |
| atching. |         |                                                                      |
| enabled` |         |                                                                      |
| `event-f | `100`   | Maximum lifecycle writes per JDBC batch                              |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| ack-db-b |         |                                                                      |
| atching. |         |                                                                      |
| max-batc |         |                                                                      |
| h-size`  |         |                                                                      |
| `event-f | `10ms`  | Maximum delay before a partially filled batch is flushed             |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| ack-db-b |         |                                                                      |
| atching. |         |                                                                      |
| flush-in |         |                                                                      |
| terval`  |         |                                                                      |
| `event-f | `10000` | Per-worker queue capacity; `submit()` blocks when full               |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| ack-db-b |         |                                                                      |
| atching. |         |                                                                      |
| queue-ca |         |                                                                      |
| pacity`  |         |                                                                      |
| `event-f | `1`     | Sharded workers; writes for one eventid always land on one worker    |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| ack-db-b |         |                                                                      |
| atching. |         |                                                                      |
| workers` |         |                                                                      |
| `event-f | `false` | Periodic deletion of old terminal events                             |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| cleanup. |         |                                                                      |
| enabled` |         |                                                                      |
| `event-f | `60m`   | How often the cleanup cycle runs                                     |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| cleanup. |         |                                                                      |
| interval |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `7d`    | Retention for `HANDLED` / `UNDEFINED` events                         |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| cleanup. |         |                                                                      |
| max-age` |         |                                                                      |
| `event-f | `30d`   | Retention for `DEAD` events (must be greater than `max-age` ); only  |
| low.publ |         | used when durable retry is configured                                |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| cleanup. |         |                                                                      |
| dead-let |         |                                                                      |
| ter-max- |         |                                                                      |
| age`     |         |                                                                      |
| `event-f | `1000`  | Rows per `DELETE` batch                                              |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| cleanup. |         |                                                                      |
| batch-si |         |                                                                      |
| ze`      |         |                                                                      |
| `event-f | `100ms` | Throttle between delete batches                                      |
| low.publ |         |                                                                      |
| isher.li |         |                                                                      |
| fecycle. |         |                                                                      |
| cleanup. |         |                                                                      |
| pause-be |         |                                                                      |
| tween-ba |         |                                                                      |
| tches`   |         |                                                                      |
| `event-f | `false` | Structured JSON logging of published events                          |
| low.publ |         |                                                                      |
| isher.lo |         |                                                                      |
| gging.en |         |                                                                      |
| abled`   |         |                                                                      |
| `event-f | `500`   | Payload truncation length (characters )                              |
| low.publ |         |                                                                      |
| isher.lo |         |                                                                      |
| gging.ma |         |                                                                      |
| x-payloa |         |                                                                      |
| d-length |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `Accept | Event simple names excluded from structured logs                     |
| low.publ |  edAck` |                                                                      |
| isher.lo | ,       |                                                                      |
| gging.ex | `NoHand |                                                                      |
| cluded-e |  lerAck |                                                                      |
| vents`   | ` ,     |                                                                      |
|          | `Succes |                                                                      |
|          |  sAck`  |                                                                      |
|          | ,       |                                                                      |
|          | `Failur |                                                                      |
|          |  eAck`  |                                                                      |
| `event-f | `{}`    | Per-event minimum log level (suppression threshold)                  |
| low.publ |         |                                                                      |
| isher.lo |         |                                                                      |
| gging.lo |         |                                                                      |
| g-levels |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `false` | Structured JSON logging of dispatched events                         |
| low.disp |         |                                                                      |
| atcher.l |         |                                                                      |
| ogging.e |         |                                                                      |
| nabled`  |         |                                                                      |
| `event-f | `500`   | Payload truncation length (characters )                              |
| low.disp |         |                                                                      |
| atcher.l |         |                                                                      |
| ogging.m |         |                                                                      |
| ax-paylo |         |                                                                      |
| ad-lengt |         |                                                                      |
| h`       |         |                                                                      |
| `event-f | `Accept | Event simple names excluded from structured logs                     |
| low.disp |  edAck` |                                                                      |
| atcher.l | ,       |                                                                      |
| ogging.e | `NoHand |                                                                      |
| xcluded- |  lerAck |                                                                      |
| events`  | ` ,     |                                                                      |
|          | `Succes |                                                                      |
|          |  sAck`  |                                                                      |
|          | ,       |                                                                      |
|          | `Failur |                                                                      |
|          |  eAck`  |                                                                      |
| `event-f | `{}`    | Per-event minimum log level (suppression threshold)                  |
| low.disp |         |                                                                      |
| atcher.l |         |                                                                      |
| ogging.l |         |                                                                      |
| og-level |         |                                                                      |
| s`       |         |                                                                      |
| `event-f | `0`     | Max concurrent handler executions (0 = no limit, backpressure for    |
| low.disp |         | virtual threads)                                                     |
| atcher.t |         |                                                                      |
| hread-po |         |                                                                      |
| ol.concu |         |                                                                      |
| rrency-l |         |                                                                      |
| imit`    |         |                                                                      |
| `event-f | `block` | `block` — the transport poll loop waits for a slot (zero loss);      |
| low.disp |         | `reject` — never blocks the poller, a rejected event goesto durable  |
| atcher.t |         | retry (requires `concurrenc y-limit > 0 ` + a managed-lif ecycle     |
| hread-po |         | event); recommended `reject` for Kafka. The policyis per dispatcher: |
| ol.overl |         | with mixed transports prefer `reject` + lifecycle tracking with      |
| oad-poli |         | managed events                                                       |
| cy`      |         |                                                                      |
| `event-f | `["io.g | Allowed packages for secure deserializa tion                         |
| low.disp |  ithub. |                                                                      |
| atcher.d | v ovten |                                                                      |
| eseriali | .e vent |                                                                      |
| zation.a | flo w"] |                                                                      |
| llowed-e | `       |                                                                      |
| vent-pac |         |                                                                      |
| kages`   |         |                                                                      |
| `event-f | `false` | Enable idempotent event processing (deduplicat ion by UID)           |
| low.disp |         |                                                                      |
| atcher.i |         |                                                                      |
| dempoten |         |                                                                      |
| t.enable |         |                                                                      |
| d`       |         |                                                                      |
| `event-f | `10m`   | Time-to-live for cached event UIDs                                   |
| low.disp |         |                                                                      |
| atcher.i |         |                                                                      |
| dempoten |         |                                                                      |
| t.ttl`   |         |                                                                      |
| `event-f | `10000` | Maximum entries in the idempotency cache                             |
| low.disp |         |                                                                      |
| atcher.i |         |                                                                      |
| dempoten |         |                                                                      |
| t.max-si |         |                                                                      |
| ze`      |         |                                                                      |
| `event-f | `true`  | Log warnings when duplicate events are received                      |
| low.disp |         |                                                                      |
| atcher.i |         |                                                                      |
| dempoten |         |                                                                      |
| t.warn-o |         |                                                                      |
| n-duplic |         |                                                                      |
| ate`     |         |                                                                      |
| `event-f | `false` | Emit ack events (`AcceptedA ck` / `SuccessAck ` / `FailureAck ` )    |
| low.disp |         | for lifecycle tracking                                               |
| atcher.l |         |                                                                      |
| ifecycle |         |                                                                      |
| .enabled |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `false` | Enable local + durable processing retries on the consumer            |
| low.disp |         |                                                                      |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| enabled` |         |                                                                      |
| `event-f | `10`    | Absolute cap on local retries regardlessof policy                    |
| low.disp |         |                                                                      |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| local-re |         |                                                                      |
| try-cap` |         |                                                                      |
| `event-f | `15`    | Total retries after the first attempt (local + durable)              |
| low.disp |         |                                                                      |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| total-re |         |                                                                      |
| tries`   |         |                                                                      |
| `event-f | `3`     | Local retries before handing the event to durable retry              |
| low.disp |         |                                                                      |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| local-ma |         |                                                                      |
| x-retrie |         |                                                                      |
| s`       |         |                                                                      |
| `event-f | `3s`    | Delay before the first retry                                         |
| low.disp |         |                                                                      |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| initial- |         |                                                                      |
| delay`   |         |                                                                      |
| `event-f | `2.0`   | Exponential backoff multiplier                                       |
| low.disp |         |                                                                      |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| multipli |         |                                                                      |
| er`      |         |                                                                      |
| `event-f | `10m`   | Backoff upper bound                                                  |
| low.disp |         |                                                                      |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| max-dela |         |                                                                      |
| y`       |         |                                                                      |
| `event-f | `0.5`   | Jitter fraction in `[0, 1]`                                          |
| low.disp |         |                                                                      |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| jitter`  |         |                                                                      |
| `event-f | `[]`    | Exception types that make a failure retryable; empty means all       |
| low.disp |         | exceptions are retryable                                             |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| retry-on |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `[]`    | Exception types that are never retried; wins over `retry-on`         |
| low.disp |         |                                                                      |
| atcher.p |         |                                                                      |
| rocessin |         |                                                                      |
| g-retry. |         |                                                                      |
| no-retry |         |                                                                      |
| -on`     |         |                                                                      |
| `event-f | `{}`    | Named per-listener policy overrides referenced from                  |
| low.disp |         | `@RetryPoli cy("<name>" )` (`total-ret ries`, `local-max-retries` ,  |
| atcher.p |         | `initial-de lay` , `multiplier ` , `max-delay` , `jitter` ,          |
| rocessin |         | `retry-on` , `no-retry-on` )                                         |
| g-retry. |         |                                                                      |
| policies |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `intern | Channel name referencedby event types                                |
| low.publ |  al`    |                                                                      |
| isher.ch |         |                                                                      |
| annels[] |         |                                                                      |
| .name`   |         |                                                                      |
| `event-f | `local- | Transport type: `local-queue` , `kafka` , or a custom factory bean   |
| low.publ | queue`  | name                                                                 |
| isher.ch |         |                                                                      |
| annels[] |         |                                                                      |
| .transpo |         |                                                                      |
| rts[].na |         |                                                                      |
| me`      |         |                                                                      |
| `event-f | `1000`  | Queue capacity of the outgoing transport                             |
| low.publ |         |                                                                      |
| isher.ch |         |                                                                      |
| annels[] |         |                                                                      |
| .transpo |         |                                                                      |
| rts[].ca |         |                                                                      |
| pacity`  |         |                                                                      |
| `event-f | `json`  | Serializer name (`json`, `avro` , ora registered custom serializer)  |
| low.publ |         |                                                                      |
| isher.ch |         |                                                                      |
| annels[] |         |                                                                      |
| .transpo |         |                                                                      |
| rts[].se |         |                                                                      |
| rializat |         |                                                                      |
| ion`     |         |                                                                      |
| `event-f | —       | **Required for `kafka` ** — target topic                             |
| low.publ |         |                                                                      |
| isher.ch |         |                                                                      |
| annels[] |         |                                                                      |
| .transpo |         |                                                                      |
| rts[].to |         |                                                                      |
| pics`    |         |                                                                      |
| `event-f | —       | **Required for `kafka` ** — bootstrap servers                        |
| low.publ |         |                                                                      |
| isher.ch |         |                                                                      |
| annels[] |         |                                                                      |
| .transpo |         |                                                                      |
| rts[].se |         |                                                                      |
| rvers`   |         |                                                                      |
| `event-f | `none`  | Kafka record key strategy                                            |
| low.publ |         |                                                                      |
| isher.ch |         |                                                                      |
| annels[] |         |                                                                      |
| .transpo |         |                                                                      |
| rts[].ke |         |                                                                      |
| y`       |         |                                                                      |
| `event-f | `false` | Allow a custom serializer bean to replace a built-in serializer      |
| low.seri |         |                                                                      |
| alizatio |         |                                                                      |
| n.overwr |         |                                                                      |
| ite-buil |         |                                                                      |
| tins`    |         |                                                                      |
| `event-f | `event- | Kafka consumer group id; consumersin one group split partitions      |
| low.disp | flow-gr | (competing consumers), so use a distinct group per logical service   |
| atcher.t |  oup`   |                                                                      |
| ransport |         |                                                                      |
| s[].cons |         |                                                                      |
| umer-gro |         |                                                                      |
| up`      |         |                                                                      |
| `event-f | `5s`    | Upper bound for a single `commitSync ` ; keep below                  |
| low.disp |         | `max.poll.i nterval.ms` , a timed-out commit is retried later and    |
| atcher.t |         | records maybe re-delivered                                           |
| ransport |         |                                                                      |
| s[].comm |         |                                                                      |
| it-timeo |         |                                                                      |
| ut`      |         |                                                                      |
| `event-f | `5000`  | Per-partition in-flight limit (records whose processing future has   |
| low.disp |         | not completed); the partitionis pausedat this count                  |
| atcher.t |         |                                                                      |
| ransport |         |                                                                      |
| s[].max- |         |                                                                      |
| in-fligh |         |                                                                      |
| t-record |         |                                                                      |
| s-per-pa |         |                                                                      |
| r tition |         |                                                                      |
| `        |         |                                                                      |
| `event-f | `10000` | Per-partition buffer cap (in-flight + completed-b ut-uncommit ted    |
| low.disp |         | records); must be >= in-flight; bounds per-partition memory          |
| atcher.t |         |                                                                      |
| ransport |         |                                                                      |
| s[].max- |         |                                                                      |
| buffered |         |                                                                      |
| -records |         |                                                                      |
| -per-par |         |                                                                      |
| t ition` |         |                                                                      |

---

## Usage Examples

### Minimal Configuration

```yaml
event-flow:
  enabled: true
  dispatcher.listener-packages: com.example
  publisher:
    enabled: true
    channels:
      - name: internal
        transports:
          - name: local-queue
            capacity: 1000
  dispatcher:
    enabled: true
    transports:
      - name: local-queue
        capacity: 1000
```

> **Note:** You must explicitly enable `event-flow`, `publisher`, and `dispatcher`, and configure at least one channel/transport.

### Production with Kafka

```yaml
event-flow:
  dispatcher.listener-packages: com.example.listener
  publisher:
    enabled: true
    transactional: true
    retry:
      enabled: true
      max-attempts: 3
      initial-delay: 200ms
    channels:
      - name: internal
        transports:
          - name: local-queue
            capacity: 1000
      - name: external
        transports:
          - name: kafka
            topics: events
            servers: kafka:9092
            key: process-id
  dispatcher:
    enabled: true
    thread-pool:
      concurrency-limit: 100
      overload-policy: block
    transports:
      - name: local-queue
        capacity: 1000
      - name: kafka
        topics: events
        servers: kafka:9092
        consumer-group: my-service-group
        commit-timeout: 5s
        max-in-flight-records-per-partition: 5000
        max-buffered-records-per-partition: 10000
```

> **Kafka partition key (`key`)** — optional, applies to outgoing `kafka` transports.
> Default: `none` (no key, round-robin). Supported strategies are described below.

### Kafka Partition Keys

The `key` option on an outgoing `kafka` transport controls the Kafka record key, which
determines the target partition (Kafka hashes the key; events with the same key always land
in the same partition as long as the partition count does not change). A `null` key means
round-robin.

| `key` value | Behavior |
|---|---|
| `none` (default) | No key — Kafka round-robin |
| `process-id` | Key is the event's `processId` — all events of a process/saga land in the same partition |
| `event-type` | Key is the event type class name — all events of a type land in the same partition (topic segmentation by type; may create hotspots) |
| `metadata:<name>` | Key is the named value from the `Envelope` metadata, set by the publisher |
| `bean:<beanName>` | Key is resolved by a user-defined `EventKeyResolver` Spring bean |

When a strategy cannot resolve a key (e.g. no `processId`, absent metadata entry),
the event is sent with a `null` key and Kafka distributes it round-robin.

**`metadata:` example** — the publisher sets the value at publish time:

```yaml
transports:
  - name: kafka
    topics: orders
    servers: kafka:9092
    key: metadata:orderId
```

```java
publisher.prepare(new OrderCreated(orderId, email))
    .withMetadata("orderId", orderId)
    .publish();
```

**`bean:` example** — full flexibility (payload fields, services, DB lookups):

```java
@Bean
EventKeyResolver orderKeyResolver() {
    return event -> {
        if (event instanceof Envelope<?> env && env.payload() instanceof OrderEvent o) {
            return o.orderId();
        }
        return null;
    };
}
```

```yaml
transports:
  - name: kafka
    topics: orders
    servers: kafka:9092
    key: bean:orderKeyResolver
```

### Custom Local-Queue Configuration

```yaml
event-flow:
  dispatcher.listener-packages: com.example
  publisher:
    enabled: true
    channels:
      - name: internal
        transports:
          - name: local-queue
            capacity: 500
  dispatcher:
    enabled: true
    thread-pool:
      concurrency-limit: 50
      overload-policy: block
    transports:
      - name: local-queue
        capacity: 500
```

### Disable Auto-Configuration

```yaml
event-flow:
  enabled: false
```

Then provide custom beans:

```java
@Configuration
public class CustomEventFlowConfig {
    
    @Bean
    public EventPublisher eventPublisher() {
        // Custom configuration
    }
    
    @Bean
    public EventDispatcher eventDispatcher() {
        // Custom configuration
    }
}
```

### Custom Transport Factory

Implement `OutTransportFactory` or `InTransportFactory` to add custom transport types:

```java
@Component
public class RabbitMqTransportFactory implements OutTransportFactory, InTransportFactory {

    @Override
    public String getName() {
        return "rabbitmq";
    }

    @Override
    public OutTransport createPublisher(EventFlowProperties.ChannelConfig config) {
        return new RabbitMqOutTransport(config.getRabbitMqConfig());
    }

    @Override
    public InTransport createDispatcher(EventFlowProperties.TransportConfig config) {
        return new RabbitMqInTransport(config.getRabbitMqConfig());
    }
}
```

### Custom Event Serializers

Implement `EventSerializer` and annotate with `@Component` to auto-register it in `EventSerializerFactory`:

```java
@Component
public class ProtobufEventSerializer implements EventSerializer {

    @Override
    public byte getCode() {
        return 0x03;  // Unique code (0x01=json, 0x02=msgpack are reserved)
    }

    @Override
    public String getName() {
        return "protobuf";
    }

    @Override
    public byte[] serialize(Event event) {
        // Serialize event using Protocol Buffers
        // First byte must be the code (0x03)
        byte[] data = serializeToProtobuf(event);
        return Bytes.concat(new byte[]{getCode()}, data);
    }

    @Override
    public <T extends Event> T deserialize(byte[] data, Class<T> eventType) {
        // Skip first byte (code) and deserialize
        return deserializeFromProtobuf(Arrays.copyOfRange(data, 1, data.length), eventType);
    }
}
```

The serializer will be automatically discovered and registered when `event-flow.enabled=true`.

---

## Migration from 1.3.x to 2.0.0

Version 2.0.0 includes breaking changes (package reorganization, ACK protocol expansion, Spring config rename). See [CHANGELOG.md](../CHANGELOG.md#200---unreleased) for the full list.

**Minimum required changes:**

1. Update dependency version to `2.0.0`.
2. Replace moved imports:
   - `io.github.vovten.eventflow.retry.*` → `io.github.vovten.eventflow.retry.policy.*` / `retry.local.*`
   - `io.github.vovten.eventflow.lifecycle.*Ack* / AckHandler / AckHandlerOptions` → `io.github.vovten.eventflow.lifecycle.ack.*`
   - Durable retry/store/repository classes → `io.github.vovten.eventflow.lifecycle.retry.*`
3. Rename Spring config: `event-flow.dispatcher.lifecycle.retry.*` → `event-flow.dispatcher.processing-retry.*`.
4. If you consume lifecycle acks, handle `AcceptedAck` and `NoHandlerAck` and new ack fields (`retryKind`, `attempt`, etc.).
5. If you implement `EventStore`/`EventDispatcher`/`EventHandler`/`EventHandlerRegistry`, review new default methods and contracts.

## Features

### Transactional Publishing

Events are published only after the current transaction commits:

```java
@Transactional
public void processOrder() {
    orderRepository.save(order);  // DB operation
    eventPublisher.publish(new OrderCreatedEvent(order));  // Published after commit
}
```

**Outbox mode (transactional + lifecycle):** when lifecycle publishing is enabled, the framework persists
the event row in the same business transaction and defers dispatch to after-commit (no polling on the happy path).
If the process crashes after commit but before dispatch, watchdog recovery schedules a delivery retry for stale `NEW` rows.
Set `event-flow.publisher.outbox-enabled=false` to keep legacy transactional wrapping behavior.

**Transaction-aware DataSource:** the outbox persist phase must run inside the business transaction, so the
lifecycle store needs a `DataSource` bound to the current transaction. Spring wiring applies
`TransactionAwareDataSourceProxy` automatically; non-Spring stacks must provide an equivalent.

**Non-Spring usage:** both publishers live in `event-flow-core` (same package names) and observe transactions
through the `TransactionSupport` SPI (`io.github.vovten.eventflow.publisher.transaction`). Implement the SPI for
your transaction model (for JTA: `jakarta.transaction.TransactionSynchronizationRegistry`), or pass
`TransactionSupport.none()` to publish immediately without transaction awareness.

### Retry Support

Automatic retry with exponential backoff:

```yaml
event-flow:
  publisher:
    retry:
      enabled: true
      max-attempts: 3
      initial-delay: 100ms
      multiplier: 2.0
```

### Multiple Channels

Route events through different transports:

```yaml
event-flow:
  publisher:
    channels:
      - name: external
        transports:
          - name: kafka
            topics: events
            servers: localhost:9092
```

### Coupled Local-Queue Publisher/Dispatcher

By default, publisher and dispatcher share the same local-queue queue for efficient internal communication:

```yaml
event-flow:
  dispatcher:
    transports:
      - name: local-queue
        capacity: 1000  # Shared queue size
```

---

## Architecture

### Transport Factory Pattern

The auto-configuration uses pluggable `OutTransportFactory` and `InTransportFactory` SPIs:

```
OutTransportFactory (interface)
├── LocalQueueOutTransportFactory (default)
└── KafkaOutTransportFactory (auto-discovered)

InTransportFactory (interface)
├── LocalQueueInTransportFactory (default)
└── KafkaInTransportFactory (auto-discovered)
```

New transport types can be added by implementing `OutTransportFactory` or `InTransportFactory` and annotating with `@Component`.

### Auto-Configured Beans

| Bean | Description | Override |
|------|-------------|----------|
| `springEventListenerRegistry` | Scans @EventListener methods in configured packages | Provide custom bean |
| `springEventSubscriberRegistry` | Scans EventSubscriber implementers | Provide custom bean |
| `eventHandlerRegistry` | Composite of all registries | Provide custom bean |
| `dispatcherExecutor` | Thread pool for dispatcher (virtual threads) | Provide `ExecutorService` bean |
| `localQueueProvider` | Shared queue for local-queue | Provide custom bean |
| `eventChannels` | All channels (internal + external) | Provide custom bean |
| `eventPublisher` | Main publisher with decorators | Provide `EventPublisher` bean |
| `eventDispatcher` | Main dispatcher | Provide `EventDispatcher` bean |
| `dispatcherTransports` | Additional incoming transports | Provide custom beans |
| `OutTransportFactory` / `InTransportFactory` implementations | Create transports from config | Provide custom factory |
| `EventSerializer` beans | Custom serializers auto-registered in `EventSerializerFactory` | Implement `EventSerializer` + `@Component` |

### Channel Configuration

Channels are created from `event-flow.publisher.channels`:

```yaml
event-flow:
  publisher:
    channels:
      - name: internal      # → InternalEventChannel
        transports:
          - name: local-queue
            capacity: 1000
      - name: external      # → ExternalEventChannel
        transports:
          - name: kafka
            topics: events
            servers: kafka:9092
      - name: custom        # → GenericEventChannel
        transports:
          - name: rabbitmq
            ...
```

---

## Extension Points

### Custom Transport Factory

1. Implement `OutTransportFactory` or `InTransportFactory`:

```java
@Component
public class CustomTransportFactory implements OutTransportFactory, InTransportFactory {

    @Override
    public String getName() {
        return "custom";
    }

    @Override
    public OutTransport createPublisher(EventFlowProperties.ChannelConfig config) {
        // Create outgoing transport
    }

    @Override
    public InTransport createDispatcher(EventFlowProperties.TransportConfig config) {
        // Create incoming transport
    }

    @Override
    public void validate(EventFlowProperties.ChannelConfig config) {
        // Custom validation
    }
}
```

2. Use in configuration:

```yaml
event-flow:
  publisher:
    channels:
      - name: my-channel
        transports:
          - name: custom  # Your factory type
            # Custom properties...
```

### Custom Channel Implementation

Provide your own `EventChannel` bean:

```java
@Bean
public EventChannel customChannel() {
    return new CustomEventChannel();
}
```

---

## See Also

- [event-flow.yml](src/main/resources/event-flow.yml) - Complete configuration reference
- [Event Flow Core](../event-flow-core/README.md) - Core module documentation
