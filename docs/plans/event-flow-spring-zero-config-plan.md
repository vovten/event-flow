# План: упрощение Spring-конфигурации Event Flow

**Дата:** 2026-12-06
**Статус:** Draft, обсуждение
**База:** ветка `perf/ack-db-batching`
**Цель:** сократить стартовую YAML-конфигурацию с десятков строк до нескольких,
не скрывая явное включение publisher/dispatcher и явное описание транспортов.

---

## 1. Контекст

Сейчас, чтобы включить Event Flow «целиком», пользователь пишет:

- `event-flow.enabled`;
- `event-flow.publisher.enabled`;
- `event-flow.dispatcher.enabled`;
- `publisher.channels` со списком транспортов;
- `dispatcher.transports`;
- `publisher.lifecycle.enabled` + `service-name`;
- `dispatcher.lifecycle.enabled`;
- `publisher.lifecycle.retry.delivery.enabled`;
- `publisher.lifecycle.retry.processing.enabled`;
- `dispatcher.processing-retry.enabled`;
- store, cleanup, ack-batching и т.д.

Часть значений выводится из Spring Boot без потери контроля:

- `service-name` ← `spring.application.name`;
- `listener-packages` ← пакет `@SpringBootApplication`;
- `store.type` ← наличие `DataSource`;
- Kafka `servers` / `consumer-group` ← `spring.kafka.*`;
- `auto-init-schema` ← dev-режим (явный или профиль).

При этом **publisher и dispatcher должны включаться явно**, а **транспорты
должны оставаться явно описанными** — это осознанное решение: конфигурация
должна читаться и не создавать «магических» каналов и consumer’ов.

---

## 2. Цели и non-goals

### Цели

- Убрать обязательные `service-name` и `listener-packages`, если их можно
  вывести из Spring Boot.
- Убрать повторение Kafka-настроек между publisher и dispatcher.
- Ввести **features** — явный список возможностей на стороне publisher и
  dispatcher.
- Ввести **lifecycle-пресеты** как именованные наборы features, не общий
  пресет приложения.
- Дать предсказуемый порядок разрешения: явное свойство > feature >
  lifecycle-пресет > встроенный default.
- Сохранить обратную совместимость: существующие конфигурации работают без
  изменений.

### Non-goals

- Не создавать автоматически каналы и транспорты.
- Не включать автоматически publisher/dispatcher.
- Не вводить общий `event-flow.preset: full`.
- Не менять семантику lifecycle, retry, batching и cleanup.
- Не включать destructive cleanup по умолчанию.
- Не менять Kafka-транспорт и формат событий.

---

## 3. Принципы

1. **Явное включение сторон.**
   `event-flow.publisher.enabled: true` и
   `event-flow.dispatcher.enabled: true` остаются обязательными.
   Мастер-выключатель `event-flow.enabled` сохраняется.

2. **Явные транспорты.**
   `publisher.channels` и `dispatcher.transports` остаются обязательными.
   Автогенерации `internal`/`external` каналов нет.

3. **Дефолты только там, где значение однозначно выводится.**
   `spring.application.name`, `AutoConfigurationPackages`, `DataSource`,
   `spring.kafka.*` — безопасные источники. Всё остальное — явно.

4. **Features — основной гибкий механизм.**
   Пользователь перечисляет возможности, а не десятки `enabled: true`.

5. **Lifecycle-пресет — только сахар над features.**
   Не общий пресет приложения, а именованный набор lifecycle-возможностей.

6. **Fail-fast вместо тихого включения.**
   Неизвестная feature, отсутствие зависимости или `DataSource` для durable-
   режима должны падать на старте с понятным сообщением.

---

## 4. Модель конфигурации

### 4.1. Включение сторон

```yaml
event-flow:
  enabled: true

  publisher:
    enabled: true

  dispatcher:
    enabled: true
```

Мастер-выключатель `event-flow.enabled` остаётся; без него auto-configuration
не активируется. `publisher.enabled` и `dispatcher.enabled` остаются
независимыми и по умолчанию `false`.

### 4.2. Features: publisher

```yaml
event-flow:
  publisher:
    enabled: true
    features:
      - lifecycle
      - delivery-retry
      - ack-batching
    channels:
      - name: internal
        transports:
          - name: local-queue
```

Каталог publisher-features:

| Feature | Включает | Требования |
|---|---|---|
| `lifecycle` | `publisher.lifecycle.enabled` | store (`db` или явный `in-memory`) |
| `delivery-retry` | `publisher.lifecycle.retry.delivery.enabled` | `lifecycle` |
| `processing-retry` | `publisher.lifecycle.retry.processing.enabled` | `lifecycle` |
| `ack-batching` | `publisher.lifecycle.ack-db-batching.enabled` | `lifecycle`, JDBC; на MySQL batcher не создаётся (warning) |
| `cleanup` | `publisher.lifecycle.cleanup.enabled` | `lifecycle`, JDBC |
| `in-memory-retry` | `publisher.retry.enabled` | нет |
| `logging` | `publisher.logging.enabled` | нет |

### 4.3. Features: dispatcher

```yaml
event-flow:
  dispatcher:
    enabled: true
    features:
      - lifecycle
      - processing-retry
    transports:
      - name: local-queue
```

Каталог dispatcher-features:

| Feature | Включает | Требования |
|---|---|---|
| `lifecycle` | `dispatcher.lifecycle.enabled` | нет |
| `processing-retry` | `dispatcher.processing-retry.enabled` | для durable handoff нужен `lifecycle`; локальные retry работают и без него |
| `idempotent` | `dispatcher.idempotent.enabled` | нет |
| `logging` | `dispatcher.logging.enabled` | нет |

### 4.4. Lifecycle-пресеты

Пресет — это именованный набор features, который применяется **только к
явно включённым сторонам**.

```yaml
event-flow:
  enabled: true
  lifecycle:
    preset: durable
  publisher:
    enabled: true
    channels: ...
  dispatcher:
    enabled: true
    transports: ...
```

Пресеты:

| Preset | Publisher features | Dispatcher features |
|---|---|---|
| `managed` | `lifecycle`, `delivery-retry`, `ack-batching` | `lifecycle` |
| `durable` | `managed` + `processing-retry` | `lifecycle`, `processing-retry` |
| `full` | `durable` + `cleanup` | `lifecycle`, `processing-retry` |

Правила:

- Если publisher не включён, publisher-часть пресета игнорируется.
- Если dispatcher не включён, dispatcher-часть игнорируется.
- Фактически применённый preset и features логируются на старте.
- Пресет не включает `logging`, `idempotent` и `in-memory-retry` — это не
  lifecycle-возможности.

### 4.5. Порядок разрешения

От старшего к младшему:

1. Явное свойство (`*.enabled: true|false`, `*.retry.delivery.enabled: false`).
2. Явный список `features`.
3. `event-flow.lifecycle.preset`.
4. Встроенный default (`false` для всех `enabled`).

Чтобы это работало, feature-controlled `enabled`-поля должны быть
**tri-state** (`Boolean`): `null` = «не задано», `true/false` = явное решение.
Иначе нельзя отличить `false` по умолчанию от `false`, которым пользователь
хочет выключить feature из пресета.

Пример: preset `durable` включает `delivery-retry`, но пользователь хочет
его выключить:

```yaml
event-flow:
  lifecycle:
    preset: durable
  publisher:
    enabled: true
    lifecycle:
      retry:
        delivery:
          enabled: false   # явный false побеждает preset
```

Features и preset **аддитивны**: preset задаёт базу, features добавляют
возможности, явные `enabled` переопределяют итог. Неизвестная feature —
ошибка старта.

---

## 5. Автовыводимые значения

| Свойство | Источник | Приоритет |
|---|---|---|
| `publisher.lifecycle.service-name` | `spring.application.name` | явное значение > Spring |
| `dispatcher.listener-packages` | пакет `@SpringBootApplication` (`AutoConfigurationPackages`) | явное значение > Spring |
| `publisher.lifecycle.store.type` | `db`, если есть `DataSource`; иначе `in-memory` или fail-fast | явное значение > вывод |
| `publisher.lifecycle.store.auto-init-schema` | `false`; `true` только при `event-flow.development=true` (или dev/local profile как fallback) | явное значение > вывод |
| Kafka `servers` | `spring.kafka.bootstrap-servers` | свойство транспорта > Spring |
| Kafka `consumer-group` | `spring.kafka.consumer.group-id` → `spring.application.name` → `event-flow-group` | свойство транспорта > Spring |
| `publisher.db-executor.parallelism` | опционально: `min(32, Hikari maximumPoolSize)` | явное значение > вывод |

Важно: **транспорт всё равно должен быть явно указан** в `channels`/
`transports`; автовыводятся только его параметры.

Пример Kafka без повторения `servers`/`group`:

```yaml
spring:
  application:
    name: order-service
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: order-service

event-flow:
  enabled: true
  publisher:
    enabled: true
    channels:
      - name: external
        transports:
          - name: kafka
            topics: events
  dispatcher:
    enabled: true
    transports:
      - name: kafka
        topics: events
```

---

## 6. Kafka-клиенты: вынести захардкоженные настройки в конфиг

В 2.0.0 часть Kafka-настроек задана в коде и не выводится в Spring-конфиг.
Поэтому Kafka-транспорт можно разгонять только косвенно (лимитами
dispatcher’а, размером пула, broker’ом), а для реального роста нужны новые
конфиг-ручки — то есть правка библиотеки.

### 6.1. Что сейчас захардкожено

Producer (`AbstractKafkaOutTransport.buildProducerProperties`):

| Настройка | Значение |
|---|---|
| `acks` | `all` |
| `enable.idempotence` | `true` |
| `retries` | `3` |
| `delivery.timeout.ms` | `35000` |
| `batch.size` | `131072` (128 KB) |
| `linger.ms` | `10` |
| `compression.type` | `snappy` |
| `max.request.size` | library default |
| `buffer.memory` | library default |
| `max.block.ms` | library default |

Consumer (`KafkaConsumerProperties.applyAtLeastOnceDefaults`):

| Настройка | Значение |
|---|---|
| `enable.auto.commit` | `false` |
| `auto.offset.reset` | `earliest` |
| `max.poll.records` | `1000` |
| `fetch.min.bytes` | `524288` (512 KB) |
| `fetch.max.wait.ms` | `500` |

Это безопасные at-least-once дефолты, но они должны быть **переопределяемыми
из Spring-конфига**, а не требовать пересборки библиотеки.

### 6.2. Предлагаемая конфигурация

Типизированные ручки для частых настроек + `properties` как escape hatch:

```yaml
event-flow:
  publisher:
    channels:
      - name: external
        transports:
          - name: kafka
            topics: events
            producer:
              acks: all
              enable-idempotence: true
              linger-ms: 10
              batch-size: 131072
              compression-type: snappy
              max-request-size: 1048576
              properties:
                client.dns.lookup: use_all_dns_ips
  dispatcher:
    transports:
      - name: kafka
        topics: events
        consumer:
          max-poll-records: 1000
          fetch-min-bytes: 524288
          fetch-max-wait-ms: 500
          properties:
            max.poll.interval.ms: 300000
```

Правила:

- `producer.*` / `consumer.*` — типизированные и валидируемые ручки для
  ключевых настроек.
- `properties` — `Map<String, String>` для остальных Kafka-клиентских
  свойств; передаётся в `KafkaProducer`/`KafkaConsumer` как есть.
- Явная настройка > `spring.kafka.producer.*`/`spring.kafka.consumer.*`
  (если автовывод включён) > встроенный library default.
- Дефолты 2.0.0 сохраняются; меняется только возможность override.

### 6.3. Реализация

- Расширить `TransportConfig`:
  - `KafkaProducerConfig producer`;
  - `KafkaConsumerConfig consumer`;
  - `Map<String, String> properties`.
- `KafkaOutTransportFactory` собирает `Properties` из typed-полей +
  `properties` и передаёт в существующий
  `KafkaOutTransport(Properties, topic, serializer, keyResolver)`.
- `KafkaInTransportFactory` делает то же для consumer и передаёт в
  `KafkaInTransport(Properties, topics, groupId, ...)`.
- Валидация:
  - `acks` ∈ `all|1|0`;
  - `compression-type` ∈ поддерживаемые Kafka значения;
  - `batch-size`, `linger-ms`, `fetch-min-bytes`, `max-poll-records`,
    `fetch-max-wait-ms` — положительные;
  - `properties` не должен молча переопределять обязательные ключи
    (deserializers, group id) — либо warning, либо fail-fast.
- Логировать effective producer/consumer properties без секретов.

### 6.4. Тесты

- Без override effective properties совпадают с дефолтами 2.0.0.
- Typed-поля переопределяют default.
- `properties` переопределяет typed/default.
- Невалидные значения — fail-fast.
- Spring-контекст собирает Kafka-транспорт с override.
- `spring.kafka.*` как fallback (если реализуем автовывод).

---

## 7. Валидация и ошибки

Fail-fast на старте:

- `features` содержит неизвестное имя — перечислить допустимые.
- `delivery-retry` / `processing-retry` / `ack-batching` / `cleanup` без
  `lifecycle` — сообщить, что feature требует `lifecycle` или preset.
- `publisher.lifecycle` без `DataSource` и без `store.type=in-memory` —
  сообщить, как задать `spring.datasource.*` или выбрать in-memory.
- `publisher.enabled=true` без `channels` — ошибка (не warning с пустым
  publisher).
- `dispatcher.enabled=true` без `transports` — ошибка.
- `dispatcher.lifecycle` без `spring.application.name` и без явного
  `service-name` — ошибка.
- `dispatcher.features: [processing-retry]` без `lifecycle`:
  локальные retry допустимы; durable handoff недоступен — warning, не error.
- `ack-batching` на MySQL: batcher не создаётся — warning с объяснением.

Сообщения должны содержать точное имя свойства и пример исправления.

---

## 8. Примеры

### 8.1. Минимум: internal local-queue

```yaml
event-flow:
  enabled: true
  publisher:
    enabled: true
    channels:
      - name: internal
        transports:
          - name: local-queue
  dispatcher:
    enabled: true
    transports:
      - name: local-queue
```

`service-name` и `listener-packages` выводятся из Spring Boot. Без lifecycle
и без БД.

### 8.2. Features: lifecycle без processing-retry

```yaml
event-flow:
  enabled: true
  publisher:
    enabled: true
    features: [lifecycle, delivery-retry, ack-batching]
    channels:
      - name: internal
        transports:
          - name: local-queue
  dispatcher:
    enabled: true
    features: [lifecycle]
    transports:
      - name: local-queue
```

### 8.3. Lifecycle-preset: durable

```yaml
event-flow:
  enabled: true
  lifecycle:
    preset: durable
  publisher:
    enabled: true
    channels:
      - name: internal
        transports:
          - name: local-queue
  dispatcher:
    enabled: true
    transports:
      - name: local-queue
```

Плюс `spring.datasource.*` и `spring.application.name`.

### 8.4. Явное выключение части пресета

```yaml
event-flow:
  lifecycle:
    preset: durable
  publisher:
    enabled: true
    lifecycle:
      retry:
        processing:
          enabled: false   # оставляем только delivery-retry
```

---

## 9. Этапы реализации

### Phase 1 — фундамент: tri-state и resolver

- Перевести feature-controlled `enabled`-поля в `Boolean` (или ввести
  отдельные `effective`-резолверы, не ломая публичные getter’ы).
- Добавить `EventFlowFeatureResolver`, который:
  - читает `features` и `event-flow.lifecycle.preset`;
  - разрешает итоговые `enabled`-значения;
  - пишет DEBUG/INFO-лог эффективной конфигурации.
- Покрыть unit-тестами порядок приоритетов.
- Поведение без `features`/`preset` не меняется.

### Phase 2 — features

- Добавить `publisher.features` и `dispatcher.features`.
- Валидация имён и зависимостей.
- Маппинг feature → `enabled`-свойства.
- Start-up лог: `resolved publisher features: [...]`.
- Fail-fast сообщения.

### Phase 3 — lifecycle-пресеты

- Добавить `event-flow.lifecycle.preset`.
- Разворачивать preset в features только для включённых сторон.
- Пресет не переопределяет явные `enabled`.
- Тесты: preset на обе стороны, preset только с publisher, preset только
  с dispatcher, явный `false` поверх preset.

### Phase 4 — автовывод значений

- `service-name` ← `spring.application.name`.
- `listener-packages` ← `AutoConfigurationPackages`.
- `store.type` ← `DataSource`.
- Kafka `servers` / `consumer-group` ← `spring.kafka.*`.
- `event-flow.development` для `auto-init-schema` (явный флаг; профили —
  опциональный fallback).
- Логировать каждое выведенное значение и источник.

### Phase 5 — Kafka client tuning

- Расширить `TransportConfig` typed-полями producer/consumer и
  `properties: Map<String, String>`.
- Прокинуть effective properties в `KafkaOutTransport`/`KafkaInTransport`.
- Сохранить текущие дефолты; добавить валидацию и лог effective конфигурации.
- Тесты: defaults, typed override, generic properties override, fail-fast.
- Это единственный способ реально масштабировать Kafka-транспорт без правки
  библиотеки; без этого этапа остальные упрощения конфигурации не снимают
  потолок транспорта.

### Phase 6 — документация и миграция

- Quickstart на 3–10 строк.
- Каталог features и пресетов.
- Таблица приоритетов.
- Примеры Kafka без дублирования `servers`.
- Раздел «что остаётся явным и почему».
- CHANGELOG.

### Phase 7 — опционально

- Вывод `db-executor.parallelism` из Hikari `maximumPoolSize`.
- Единый top-level `transports` с направлениями in/out (только если явные
  каналы окажутся слишком громоздкими).
- Алиасы старых имён свойств.

---

## 10. Тесты

**Unit**
- Парсинг `features`, неизвестная feature → ошибка.
- Preset → features для publisher/dispatcher.
- Preset применяется только к включённым сторонам.
- Явный `enabled: true/false` переопределяет feature/preset.
- Feature без зависимости → ошибка.
- `processing-retry` без `lifecycle` → warning/local-only.
- `ack-batching` на MySQL → warning, batcher не создаётся.
- Kafka effective properties: текущие defaults без override.
- Kafka typed-поля (`acks`, `linger.ms`, `batch.size`, `compression.type`,
  `max.poll.records`, `fetch.min.bytes`) переопределяют defaults.
- Kafka `properties` переопределяет typed/default; невалидные значения —
  fail-fast.

**Spring context**
- Минимальный контекст: publisher+dispatcher+local-queue, `service-name` и
  `listener-packages` выведены.
- Features включают ровно ожидаемые beans.
- Preset `managed`/`durable`/`full` включает ожидаемые beans.
- Publisher без `channels` → fail-fast.
- Dispatcher без `transports` → fail-fast.
- Durable без `DataSource` → fail-fast.
- Kafka defaults из `spring.kafka.*` при явном транспорте.
- Kafka producer/consumer overrides из YAML доходят до `KafkaProducer`/
  `KafkaConsumer` (включая `properties`).
- Нет автоматически созданных каналов/транспортов.

**Backward compatibility**
- Существующие конфигурации без `features`/`preset` работают как раньше.
- Явные `enabled`-свойства сохраняют прежнее поведение.

---

## 11. Риски и митигации

| Риск | Митигация |
|---|---|
| Сложный порядок приоритетов | Один resolver, unit-тесты, start-up лог эффективных значений |
| «Магия» автовывода | Явное значение всегда побеждает; лог источника значения |
| Случайное включение cleanup | Cleanup только в `full` или явно; никогда по умолчанию |
| DDL в production | `auto-init-schema=false` по умолчанию; только `event-flow.development=true` или dev-profile |
| Несовместимость со старыми свойствами | `features`/`preset` — новый слой; старые свойства не удаляются |
| Feature names становятся API | Зафиксировать имена в docs, неизвестные имена — fail-fast |
| Дублирование features и `enabled` | Лог эффективной конфигурации, явное precedence |
| Kafka-дефолты конфликтуют с явной настройкой | Свойство транспорта всегда приоритетнее `spring.kafka.*` |
| Kafka-клиентские настройки захардкожены | Phase 5: typed-ручки + `properties`; текущие дефолты не меняются, появляется override |
| Слишком широкий `properties`-escape-hatch | Документировать, логировать effective values, валидировать обязательные ключи |

---

## 12. Открытые вопросы

1. **Мастер-выключатель.** Оставить `event-flow.enabled=false` по умолчанию
   (нужны 3 явные строки) или сделать `true`, оставив publisher/dispatcher
   выключенными?
2. **Область lifecycle-пресета.** Один `event-flow.lifecycle.preset` на обе
   стороны или отдельные `publisher.lifecycle.preset` /
   `dispatcher.lifecycle.preset`?
3. **Аддитивность.** Preset + features аддитивны (рекомендуется) или
   `features` полностью заменяет preset?
4. **`processing-retry` без lifecycle.** Разрешать локальные retry с warning
   или требовать `lifecycle` всегда?
5. **Dev-детект.** Только явный `event-flow.development=true` или ещё
   автоопределение по `dev`/`local` профилям?
6. **Kafka.** Подхватывать `spring.kafka.*` как дефолты (рекомендуется) или
   требовать явные `servers`/`consumer-group` всегда?
7. **`db-executor.parallelism`.** Оставить `32` или выводить из Hikari
   `maximumPoolSize`?
8. **Kafka tuning surface.** Только типизированные `producer.*`/`consumer.*`,
   только generic `properties`, или оба (рекомендуется оба)?

---

## 13. История

- **2026-12-06:** план создан. Зафиксированы: явное включение publisher и
  dispatcher, явные транспорты, features как основной механизм, lifecycle-
  пресеты вместо общего пресета, автовывод service-name/listener-packages/
  DataSource/spring.kafka, fail-fast валидация.
- **2026-12-06 (Kafka):** добавлен раздел о захардкоженных Kafka-настройках
  2.0.0. Зафиксированы текущие значения producer/consumer defaults и
  предложены typed-ручки `producer.*`/`consumer.*` + generic `properties`,
  с сохранением текущих дефолтов и приоритетом явной настройки.
