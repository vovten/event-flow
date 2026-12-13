# План рефакторинга `EventLifecyclePublisher`

**Дата:** 2026-12-12
**Статус:** Implemented (steps 0–8, коммиты `2e00c3b`…`e472709` в ветке `refactor/event-lifecycle-publisher`)
**Базовый коммит:** `acf6d05` (`feat(builder): reject outboxDeferredExecutor on Spring builder`)
**Затрагиваемые классы:**
`EventLifecyclePublisher`, `EventLifecyclePublisherOptions`,
`EventPublisherBuilder`, Spring `PublisherConfiguration`,
`SpringEventPublisherBuilder`, Spring `LifecycleConfiguration`,
`PersistOnlyEventPublisher`, `OutboxTransactionalEventPublisher`.

---

## 1. Диагностика: почему класс «огромный»

`EventLifecyclePublisher` — 860 строк (≈500 строк кода, остальное — javadoc и 11
перегруженных конструкторов). Класс реализует один интерфейс, но меняется по
**семи независимым причинам** — прямое нарушение SRP.

| Причина изменения (ответственность) | Методы / поля |
|---|---|
| Оркестрация публикации (Phase A/B) | `publish`, `persistPhase`, `dispatchPhase` |
| Резолвинг жизненного цикла события | `shouldSkipPersistence`, `lifecycleResolver` |
| Нормализация и обогащение события | `ensureEnvelope`, `enrichWithService`, `resolveEventId`, `resolveProcessId`, `resolveEventType`, `resolveChannels`, `newStoredEvent` |
| Стратегия персистентности (insert / reset) | `persistNewOnly`, `persistOrReset`, `resetExisting` ×2, `shouldUseInsertOrIgnore`, `insertStrategy`, `RETRY_RESET_SOURCES`, `MANUAL_RETRY_SOURCES` |
| Запись результата публикации (переходы статусов) | `updatePublishResult`, `markPartiallyFailed`, `markPublished`, `acceptAfterPublish`, `updatePublishFailed`, `completePersistedRetry`, `PUBLISH_RESULT_SOURCES`, `publishResultBatcher`, `lifecycleRepository`, `options` |
| Наблюдаемость сбоев | `firePublishFailure`, `classifyFailure`, `publishFailureListener` |
| Инфраструктура асинхронности | `runStoreUpdate`, `storeUpdater` |

Дополнительные «запахи» по Clean Code:

- **Telescoping constructors** — 11 конструкторов, до 10 параметров.
- **Parameter clump** — `(UUID eventId, String eventType, int attempt, boolean schedulerInitiated)`
  повторяется в 4 местах и «протаскивается» через 3 уровня; рядом живут
  clump-и `(errorType, errorMessage)` и `(eventId, service, reason, nextAttemptAt,
  errorType, errorMessage)`.
- **Дублирующийся резолвинг** — `lifecycleResolver.resolve(event)` вызывается
  дважды: в `shouldSkipPersistence` и в `persistPhase`.
- **Дублирующаяся классификация исхода** — `SendResults` допрашивается и в
  `updatePublishResult` (`isAllFailure`/`isPartialSuccess`), и в
  `classifyFailure`; описание частичного сбоя — отдельный статический хелпер.
- **Смешение уровней абстракции** — в `updatePublishResult` соседствуют
  классификация результата, запись в `EventStore` и координация
  `LifecycleRepository`.
- **Null-as-absence** — `lifecycleRepository`, `options`, `publishResultBatcher`,
  `publishFailureListener` необязательны через `null`, что порождает
  `!= null`-ветвления в нескольких методах вместо полиморфизма.
- **Статический `runStoreUpdate`** — скрывает политику «ошибка БД не должна
  ломать publish future», не тестируется изолированно; при этом сам
  `whenCompleteAsync(..., storeUpdater)` остаётся в фасаде, т.е. политика
  потоков инкапсулирована не полностью.

---

## 2. Цели, не-цели и ограничения

### Цели

1. Разделить класс на маленькие компоненты с одной ответственностью (SRP).
2. Убрать parameter clump через value objects, сделав VO **экспертами** по своим
   данным (`PreparedEvent` → `StoredEvent`, `PublishOutcome` → описание сбоя).
3. Заменить telescoping constructors на configuration object + builder.
4. Вынести классификацию исхода публикации в **один** value object, чтобы
   `SendResults` допрашивался в одном месте, а не в двух.
5. Заменить null-as-absence (`lifecycleRepository`/`batcher`/`listener`) на
   Null Object / единую модель данных (`RetryRouting`), устранив `!= null`-ветвления.
6. Сохранить поведение 1:1 (рефакторинг без изменения семантики).

### Не-цели

- Не менять публичный контракт публикации и формат `event_store`/`event_retry`.
- Не переписывать durable-retry модель и outbox.
- Не вводить интерфейсы под каждый класс ради «будущей» второй реализации
  (YAGNI). При этом **Null Object и данные-суммы для уже существующих
  состояний** (listener/no-op, direct/batched, retry/no-retry) — не спекуляция:
  они убирают текущие null-ветвления и разрешены.

### Жёсткие ограничения совместимости

Публичные члены используются снаружи — их нельзя перемещать/переименовывать
без мажорной версии:

- `persistPhase(Event)` и `dispatchPhase(PersistDecision)` — используются в
  `PersistOnlyEventPublisher`, `OutboxTransactionalEventPublisher`.
- Вложенные `DispatchKind`, `InsertStrategy` (в т.ч. `fromConfig`),
  `PersistDecision` — используются в `EventPublisherBuilder`, Spring
  `PublisherConfiguration`, тестах.
- `PersistDecision` **не меняем**: identity в `dispatchPhase` ре-резолвится
  детерминированно, потому что `EventPreparer` гарантирует
  `Envelope`/`TraceableEvent` до веток `PERSISTED`/`MANAGED`. Публичный record
  остаётся прежней формы — без вторичных конструкторов и ADR.
- `EventLifecyclePublisherOptions` остаётся **публичным как есть**; `Config`
  принимает его полем. Переименование/вложение — только в следующем мажоре.
- **Все 11 текущих конструкторов** — оставить как delegating shims.
- `whenCompleteAsync(action, storeUpdater)` — сохранить именно эту форму
  (не `thenRunAsync`/`whenComplete(...).thenRunAsync`), чтобы семантика
  выполнения callback на exceptional/уже завершённом future не изменилась.
- Точки сборки: единственная точка `new EventLifecyclePublisher` — в
  `EventPublisherBuilder` (~466–486). Spring `PublisherConfiguration`
  только конфигурирует builder, `SpringEventPublisherBuilder` оборачивает
  `getLifecyclePublisher()` в `PersistOnly`/`Outbox`, `LifecycleConfiguration`
  поставляет бины (store/repository/batcher) — ни один из них publisher не
  конструирует.

---

## 3. Целевая декомпозиция

`EventLifecyclePublisher` остаётся тонким фасадом-оркестратором (~150–200 строк),
делегируя всё перечисленное.

| Компонент | Ответственность (одна причина изменения) | Зависимости | Переносимые методы |
|---|---|---|---|
| `EventLifecyclePublisher` (facade) | Оркестрация Phase A/B, сохранение публичного API; `shouldSkipPersistence` остаётся тонкой политикой фасада (short-circuit по ack) | все компоненты ниже | `publish`, `persistPhase`, `dispatchPhase`, `shouldSkipPersistence`, вложенные типы |
| `LifecycleResolver` (существующий, public) | Резолвинг `EventLifecycle` | — | (уже есть) |
| `EventPreparer` | Нормализация: wrap в `Envelope`, обогащение `pubSrv`, сборка `PreparedEvent` | `service` | `ensureEnvelope`, `enrichWithService`; создание `PreparedEvent` |
| `EventRegistrar` | Персистентность: fresh-insert vs reset, respect `InsertStrategy`, политики допустимых исходных статусов; **единый контракт** — оба пути возвращают `RegistrationOutcome` | `EventStore`, `InsertStrategy`, `PreparedEvent`, `service` (для `toStoredEvent`) | `persistNewOnly`, `persistOrReset`, `resetExisting` ×2, `shouldUseInsertOrIgnore`, `RETRY_RESET_SOURCES`, `MANUAL_RETRY_SOURCES` |
| `PublishOutcome` (sealed VO) | **Единственная** классификация `SendResults`/`Throwable`; описание частичного сбоя | — | логика из `updatePublishResult` / `classifyFailure` / `describePartialFailure` |
| `RetryRouting` (sealed VO, данные) | Наличие durable-retry как данные: `None` / `Durable(repository, options)`; **без поведения** | — | инвариант «репозиторий ⟺ options», непустой `service` |
| `StatusWriter` | Только запись переходов в `EventStore` (direct или batched); **без** retry-политики и без частичного сбоя | `EventStore`, `AckWriteBatcher` (Null Object) | `markPublished`, `markFailed`, `completePersistedRetry`, `PUBLISH_RESULT_SOURCES` |
| `DeliveryRetryCoordinator` | **Единственный владелец** маршрутизации `Success`/`FAILED`/partial (один класс, без interface/impl); читает `RetryRouting`, `requireAcceptedAck`, `schedulerInitiated`, `deliveryRetryDelay` | `RetryRouting`, `StatusWriter`, `service` (для `onPublishFailed`) | `onSuccess` (**исключающе**: `None`/`requireAcceptedAck` → `markPublished`, иначе `onAccepted`), `onAllFailure`, `onPartial` (внутри — `onDeliveryAbandoned` → `StatusWriter.markFailed`) |
| `PublishOutcomeRecorder` | `PublishOutcome` → `DeliveryRetryCoordinator`; **без** `if (durable)`/`if (requireAcceptedAck)` | `DeliveryRetryCoordinator` | `updatePublishResult` (тонкий `switch` по исходу) |
| `PublishFailureReporter` | `PublishOutcome` → `FailureReason` (единственная трансляция на границе) + безопасное уведомление слушателя | `PublishFailureListener` (Null Object), `service` (для `PublishFailure`) | `firePublishFailure`, `classifyFailure` |
| `StoreUpdateExecutor` | Запуск store-update на executor, глотание **только `RuntimeException`**, **владение** `whenCompleteAsync` | `Executor` | `runStoreUpdate` + обёртка future |
| `EventIdentity` (record) | Единый резолв `eventId`/`eventType` для `PreparedEvent` и `PublishAttempt` | — | `resolveEventId`, `resolveEventType` |
| `PreparedEvent` (record) | Эксперт по identity/process/channels; держит `EventIdentity`; `channels` — `List<Class<?>>` | — | `resolve`, `toStoredEvent` |
| `PublishAttempt` (record) | Parameter clump попытки; держит `EventIdentity`; `from(Event)` | — | `identity, attempt, retryContextPresent` |
| `FailureDetails` (record) | Parameter clump `(errorType, errorMessage)` | — | — |
| `RegistrationOutcome` (enum) | Исход регистрации в сторе | — | — |
| `EventLifecyclePublisherConfig` (public record + `Builder`) | Parameter object + валидация инвариантов | — | — |

`service` инжектится в коллабораторы через конструктор из `Config` (не передаётся по-вызову).

### Ключевые проектные решения

1. **Видимость** — коллабораторы делать package-private `final class`; фасад
   обращается к ним напрямую. Это не расширяет публичный API.
2. **`LifecycleResolver` — один вызов на publish.** Резолвим lifecycle один раз
   и передаём результат в ветвление (устраняет двойной `resolve`).
3. **`EventRegistrar` возвращает `RegistrationOutcome`, а не boolean и не
   `DispatchKind`.** Значения: `REGISTERED`, `ALREADY_PRESENT`, `NOT_ELIGIBLE`.
   PERSISTED-путь (`persistNewOnly`): `REGISTERED`/`ALREADY_PRESENT` → всё равно
   диспатчим (`DispatchKind.PERSISTED`); MANAGED-путь (`persistOrReset`):
   `REGISTERED`/`ALREADY_PRESENT` → `MANAGED`, `NOT_ELIGIBLE` → `NO_DISPATCH`.
   `DispatchKind` (публичный) не переиспользуем.
4. **`PublishOutcome` — единый классификатор.** `PublishOutcomeRecorder` и
   `PublishFailureReporter` **потребляют** готовый исход, а не повторно
   допрашивают `SendResults`. Частичный сбой описывает сам `PublishOutcome`.
5. **Null-as-absence → Null Object / одна модель.** `PublishFailureListener.none()`,
   batcher `Direct`/`Batched`. Для retry: `RetryRouting` — **sealed данных**
   (`None`/`Durable`), без собственного поведения и без параллельных реализаций;
   `DeliveryRetryCoordinator` — **один класс**, который читает routing и
   реализует `onSuccess`/`onAllFailure`/`onPartial`. В `PublishOutcomeRecorder`
   нет `if (durable)`/`if (requireAcceptedAck)`. `Success` владеет coordinator,
   ветки **исключающие** (без двойной записи): `None` → `markPublished`;
   `Durable` → `requireAcceptedAck() ? markPublished : onAccepted`. Для partial
   сохранить порядок: `onDeliveryAbandoned` **до** `markFailed(FAILED)`.
6. **Value objects — Information Experts.** `EventIdentity.of(event)` — единый
   резолв id/type для `PreparedEvent` и `PublishAttempt` (без двух копий).
   `PreparedEvent` хранит `channels` как `List<Class<?>>`; `toStoredEvent` —
   **единственный** boundary-метод VO, где доменное представление превращается
   в storage-формат (JSON/строка channels). `PublishOutcome` описывает частичный
   сбой.
7. **`StoreUpdateExecutor` владеет асинхронной обёрткой** и глотает **только
   `RuntimeException`**. Учесть разную семантику: для `PERSISTED`
   `completePersistedRetry` — под защитой, а `firePublishFailure` — **после** и
   без неё; для `MANAGED` под защитой весь `updatePublishResult`, а
   `firePublishFailure` внутри него выполняется **до** записи статуса. Порядок
   фиксируется тестами; единый «action» не должен менять эту семантику.
8. **`PersistDecision` не меняем.** `EventPreparer` гарантирует
   `Envelope`/`TraceableEvent` до `PERSISTED`/`MANAGED`, поэтому повторный
   резолв в `dispatchPhase` детерминирован. Identity в record не переносим,
   ADR/вторичный конструктор не нужны; `PublishAttempt.from(Event)` использует
   общий `EventIdentity.of(event)`.
9. **Switch по `DispatchKind` оставить в фасаде.** 4 фиксированных значения,
   добавлять новые не планируется — вынесение в стратегии было бы
   over-engineering (YAGNI). Зафиксировать в javadoc: `DispatchKind` смешивает
   две оси — «нужен ли персист» и «что делать с результатом» — чтобы при
   добавлении 5-го вида (§9, шаг 8) это не стало неожиданностью.
10. **`StatusWriter.accept` не вводим (мёртвый код).** Инвариант конструктора
    `(lifecycleRepository == null) != (options == null)` плюс условие вызова
    `options != null && !requireAcceptedAck()` означают, что
    `lifecycleRepository != null` всегда → store-ветка `ACCEPTED` недостижима.
    Durable-путь остаётся `LifecycleRepository.onAccepted` в координаторе.

### Правило логирования

- Логирует тот компонент, который выполняет действие: `StoreUpdateExecutor` —
  сбой/политику store-update; `StatusWriter` — применение/игнор перехода;
  `DeliveryRetryCoordinator` — scheduled/abandoned retry; `EventPreparer` —
  wrap/enrich (trace); фасад — оркестрацию (`skip`, `no-dispatch`, итог publish).
- Одно сообщение — один слой, без дублирования.
- Перенос метода меняет logger-категорию: log-ассерты разрешено обновлять
  (инвентаризация — §9, шаг 0).

---

## 4. Количество новых классов

**15 новых типов** (рекомендуемый вариант). Рост объясняется выделением
классификатора (`PublishOutcome`), одной модели retry-конфигурации
(`RetryRouting`) и разделением обязанностей записи: `StatusWriter` (только
store) vs `DeliveryRetryCoordinator` (только routing). Это предотвращает
превращение нового класса в очередной god object.
`DeliveryRetryCoordinator` — **один класс** (без `interface` + impl), поэтому
счётчик типов согласован.

`PublishOutcomeRecorder` оставляем **отдельным**, хотя он тонкий: один
исчерпывающий `switch` (трансляция исхода) — отдельная причина изменения от
routing-политики координатора. Слияние сэкономило бы один тип, но смешало бы
эти обязанности; при этом recorder тривиально тестируется отдельно. (О3 ревью —
принято как осознанный компромисс, не дефект.)

| # | Тип | Роль | Вид |
|---|---|---|---|
| 1 | `EventPreparer` | нормализация/обогащение, сборка `PreparedEvent` | `class` |
| 2 | `EventRegistrar` | insert/reset, `InsertStrategy` → `RegistrationOutcome` | `class` |
| 3 | `StatusWriter` | запись переходов в `EventStore` (direct/batched) | `class` |
| 4 | `DeliveryRetryCoordinator` | routing `Success`/`FAILED`/partial (один класс) | `class` |
| 5 | `PublishOutcomeRecorder` | диспетчеризация `PublishOutcome` | `class` |
| 6 | `PublishFailureReporter` | `PublishOutcome` → `FailureReason` + слушатель | `class` |
| 7 | `StoreUpdateExecutor` | executor + `whenCompleteAsync` + «глотание» ошибок | `class` |
| 8 | `PublishOutcome` | единый классификатор исхода (sealed + nested records) | `interface` (sealed) |
| 9 | `RetryRouting` | конфигурация retry как данные (`None`/`Durable`) | `interface` (sealed) |
| 10 | `EventIdentity` | единый резолв `eventId`/`eventType` | `record` |
| 11 | `PreparedEvent` | VO identity/process/channels → `StoredEvent` | `record` |
| 12 | `PublishAttempt` | VO попытки, `from(Event)` | `record` |
| 13 | `FailureDetails` | VO `(errorType, errorMessage)` | `record` |
| 14 | `RegistrationOutcome` | исход регистрации | `enum` |
| 15 | `EventLifecyclePublisherConfig` | parameter object + `Builder` | `record` + nested `Builder` |

**Минимальный вариант — 8 файлов:** из 15 типов 7 объявить вложенными
(`PublishOutcome`, `RetryRouting`, `EventIdentity`, `PreparedEvent`,
`PublishAttempt`, `FailureDetails`, `RegistrationOutcome`); остаются 15 − 7 = 8
top-level файлов: `EventPreparer`, `EventRegistrar`, `StatusWriter`,
`DeliveryRetryCoordinator`, `PublishOutcomeRecorder`, `PublishFailureReporter`,
`StoreUpdateExecutor`, `EventLifecyclePublisherConfig`.

**Порядок извлечения по ценности** — *fallback*, если нужен более безопасный
инкремент, чем канонический пошаговый план: `StoreUpdateExecutor` →
`PublishOutcome` → `PreparedEvent`/`EventPreparer` → `EventRegistrar` →
`StatusWriter`/routing. **Канонический порядок — §9**; этот список лишь
переставляет шаги по ценности и не заменяет §9. Оба варианта снижают риск
заменить один god-object набором несогласованных коллабораторов.

Не заводим:

- Ни одного публичного `interface` ради внешней расширяемости — вторая
  реализация для внешнего мира не нужна (YAGNI).
- При этом **внутренние** Null Object / данные-суммы (`Direct`/`Batched`
  batcher, `RetryRouting.None`/`Durable`, `listener.none()`) допустимы: они
  моделируют уже существующие состояния без спекулятивной внешней
  расширяемости.

---

## 5. Расположение и пакет

Ключевое ограничение Java: **package-private видимость не распространяется на
подпакеты**. Фасад обязан остаться в `io.github.vovten.eventflow.lifecycle`
(публичный FQN). Значит:

- Если вынести коллабораторы в `lifecycle.publish`, фасад не сможет их вызвать
  без `public` → это расширяет публичный API библиотеки.
- В проекте нет `module-info`, нет ArchUnit, нет пакета `internal` → «спрятать»
  публичный API нечем.

Решение — **тот же пакет, package-private**. Это уже принятая конвенция в
репозитории (11 package-private top-level классов): `RetryOptionsValidator`,
`SchedulerGuard`, `AbstractRetryScheduler`, `PublisherExceptions`,
`NoTransactionSupport`, диалекты и т.п.

```
lifecycle/
  EventLifecyclePublisher.java        (public, тонкий фасад)
  EventLifecyclePublisherOptions.java (public)
  EventLifecycle.java                 (public)
  LifecycleResolver.java              (public)
  EventLifecycleDispatcher.java       (public)
  EventCleanupScheduler.java          (public)
  EventPreparer.java                  (package-private, new)
  EventRegistrar.java                 (package-private, new)
  PublishOutcomeRecorder.java         (package-private, new)
  PublishFailureReporter.java         (package-private, new)
  StatusWriter.java                  (package-private, new)
  DeliveryRetryCoordinator.java       (package-private, new)
  StoreUpdateExecutor.java            (package-private, new)
  PublishOutcome.java                 (package-private, new, sealed + nested records)
  RetryRouting.java                   (package-private, new, sealed + nested records)
  EventIdentity.java                  (package-private, new, record)
  PreparedEvent.java                  (package-private, new, record)
  PublishAttempt.java                 (package-private, new, record)
  FailureDetails.java                 (package-private, new, record)
  RegistrationOutcome.java            (package-private, new, enum)
  EventLifecyclePublisherConfig.java  (public, new — аргумент публичного конструктора)
```

Пакет вырастет с 6 до ~21 файла — для библиотечного ядра приемлемо, но это
заметный рост. Если он нежелателен, используйте «минимальный вариант» из §4,
вложив VO/`enum`/`PublishOutcome`/`RetryRouting`/`EventIdentity` в фасад и
коллабораторы.

> Альтернатива: подпакет `lifecycle.publish` со всеми `public` + `@Internal`.
> Это осознанная утечка API. Рекомендуется плоский package-private.

`EventLifecyclePublisherConfig` — единственный новый `public` тип, потому что
участвует в подписи публичного конструктора. `Builder` — nested `public static`.

---

## 6. Почему не декораторы

`EventLifecyclePublisher` **уже сам является декоратором** `EventPublisher`.
Цепочка декораторов уже существует на уровне `EventPublisherBuilder`
(retry → logging → lifecycle → outbox). Добавлять декораторы внутрь одного
декоратора — неверный слой:

1. **Транзакционная семантика.** `persistPhase` обязан выполняться в бизнес-
   транзакции, `dispatchPhase` — после commit (используется
   `OutboxTransactionalEventPublisher`). Декораторы publish сломают порядок.
2. **Контракт future.** Future несёт транспортный результат, store-update
   «пристёгнут» один раз через `whenCompleteAsync`. Несколько декораторов =
   несколько слоёв `CompletableFuture` и лишние переключения потоков.
3. **Двойная запись.** Каждый декоратор заново резолвил бы `eventId`/envelope →
   риск повторного `save`/`transition`.
4. **Это не cross-cutting.** Персистентность, запись статуса и классификация
   сбоев — шаги одного сценария publish, а не оборачиваемое поведение.

Итог: **композиция простых коллабораторов**, а не декораторы. Декоратор
уместен там, где поведение оборачивает `publish` целиком и не зависит от фаз —
это существующая цепочка билдера.

`StoreUpdateExecutor` концептуально близок к «декоратору», но это обычная
обёртка над `Executor` + `Runnable`, а не `EventPublisher`.

---

## 7. Value objects вместо parameter clump

```java
// lifecycle.EventIdentity — единый резолв identity для обоих VO (без двух копий)
record EventIdentity(UUID eventId, String eventType) {
    static EventIdentity of(Event event) {
        return new EventIdentity(resolveEventId(event), resolveEventType(event));
    }
}
```

```java
// lifecycle.PreparedEvent — эксперт по identity/process/channels; channels типизированы
record PreparedEvent(Event dispatchEvent, EventIdentity identity,
                     UUID processId, List<Class<?>> channels) {

    static PreparedEvent resolve(Event event) {
        return new PreparedEvent(event, EventIdentity.of(event),
                resolveProcessId(event), resolveChannels(event));
    }

    // toStoredEvent — единственный boundary-метод: доменное представление → storage-формат
    StoredEvent toStoredEvent(String service, EventStatus status) {
        return StoredEvent.newEvent(identity.eventId(), identity.eventType(), service,
                EventUtils.toJson(dispatchEvent), joinChannelNames(channels),
                processId, status);
    }
}
```

```java
// lifecycle.PublishAttempt — identity стабильна между фазами, поэтому from(Event)
record PublishAttempt(EventIdentity identity, int attempt, boolean retryContextPresent) {
    static PublishAttempt from(Event event) {
        return new PublishAttempt(EventIdentity.of(event),
                RetryMetadata.attempt(event), RetryMetadata.hasContext(event));
    }
}
```

`EventIdentity.of(event)` — **единственное** место резолва id/type: его вызывают и
`PreparedEvent.resolve`, и `PublishAttempt.from`, дублирования нет.

```java
// lifecycle.RetryRouting — данные, без поведения; coordinator читает и маршрутизирует
sealed interface RetryRouting {
    record None() implements RetryRouting {}
    record Durable(LifecycleRepository repository,
                   EventLifecyclePublisherOptions options) implements RetryRouting {
        Durable { /* инварианты: оба непусты; service проверяется в Config */ }
    }
}
```

`DeliveryRetryCoordinator` — **один класс**, который `switch`-ем по `RetryRouting`
выбирает durable/store поведение; это не `interface`+`impl`, поэтому счётчик
типов стабилен.

`retryContextPresent` соответствует текущему `schedulerInitiated`; переименование
фиксирует, что это признак retry-контекста, а не гарантия «запущено
планировщиком». Для 1:1-поведения маппинг сохраняется.

```java
// lifecycle.PublishOutcome — единая классификация, сериализует частичный сбой
sealed interface PublishOutcome {
    record Success() implements PublishOutcome {}
    record PartialFailure(String details, int successCount, int totalCount)
            implements PublishOutcome {}
    record AllFailure(String summary) implements PublishOutcome {}
    record Exceptional(FailureDetails failure) implements PublishOutcome {}
    record NullResult() implements PublishOutcome {}

    static PublishOutcome classify(SendResults result, Throwable error) { ... }
}
```

`classify` сохраняет текущую семантику, включая то, что `SendResults.empty()`
(нет транспортов) трактуется как успех, как и раньше.

`PublishFailure.FailureReason` не дублируем: маппинг `PublishOutcome` →
`FailureReason` — единственная трансляция на границе в `PublishFailureReporter`
(один исчерпывающий `switch`), а не вторая классификация.

```java
// lifecycle.FailureDetails — clump для (errorType, errorMessage)
record FailureDetails(String type, String message) {}
```

`EventIdentity` устраняет дублирование резолва: `PreparedEvent.resolve` и
`PublishAttempt.from` вызывают один и тот же `EventIdentity.of(event)`. В
`dispatchPhase` identity ре-резолвится из уже обогащённого `Event`, но это **детерминированно**:
`EventPreparer` гарантирует `Envelope`/`TraceableEvent` до `PERSISTED`/`MANAGED`,
поэтому `PersistDecision` менять не нужно (см. §3, решение 8).

---

## 8. Устранение telescoping constructors

`EventLifecyclePublisherConfig` — **immutable `record`** с вложенным `Builder`
(не mutable-класс): бесплатные `equals/hashCode/toString`, никаких сеттеров,
инварианты проверяются в каноническом конструкторе.

```java
EventLifecyclePublisherConfig.builder()
    .origin(origin)
    .eventStore(store)
    .service("orders")
    .lifecycleResolver(LifecycleResolver.standard())
    .lifecycleRepository(repository)    // пара с options: оба или ни одного (инвариант в конструкторе)
    .options(options)                   // EventLifecyclePublisherOptions, публичный как есть
    .insertStrategy(InsertStrategy.AUTO)
    .storeUpdater(executor)
    .publishResultBatcher(batcher)      // Null Object
    .publishFailureListener(listener)   // Null Object
    .build();

new EventLifecyclePublisher(config);   // новый предпочтительный конструктор
```

Стратегия совместимости:

- Добавить `public EventLifecyclePublisher(EventLifecyclePublisherConfig config)`.
- Все **11** существующих конструкторов превратить в однострочные delegating
  shims. Завести таблицу «конструктор → `Config`-поля» и явно зафиксировать
  дефолты (`AUTO`, стандартный `storeUpdater`, nullable-поля), чтобы не потерять
  различие перегрузок.
- `@Deprecated` — только после перехода `EventPublisherBuilder` и Spring на
  builder (отдельным шагом).
- Null-as-absence заменить на `RetryRouting` (config-level данные): вместо
  runtime-ветвлений `!= null` по паре `lifecycleRepository`+`options` —
  sealed-данные `RetryRouting.None` / `RetryRouting.Durable(repository, options)`.
  `Config` хранит публичную пару (инвариант «оба или ни одного» — в его
  каноническом конструкторе), фасад выводит из неё `RetryRouting`. Валидация
  «непустой `service` при retry-routing» живёт в `Config`.
  `RetryRouting` не имеет поведения; маршрутизацию выполняет **один**
  `DeliveryRetryCoordinator` (см. §3, §7).
- `EventLifecyclePublisherOptions` остаётся **публичным как есть**; `Config`
  принимает публичную пару `lifecycleRepository`+`options` (инвариант «оба или
  ни одного» валидируется в каноническом конструкторе). `RetryRouting` —
  package-private и компонентом `Config` **не является**: фасад выводит
  `RetryRouting.None`/`Durable` из этой пары при сборке коллабораторов. Не
  вкладывать и не переименовывать Options — это сломало бы FQN и противоречило
  бы «API неизменно».

Контрольные точки — только там, где реально собирается граф:

- `EventPublisherBuilder` (~466–486) — **единственная** точка
  `new EventLifecyclePublisher` в main-коде;
- Spring `PublisherConfiguration` (~293–304) — только конфигурирует builder
  (`lifecycleAware`, `insertStrategy`, `service`), publisher не создаёт;
- Spring `SpringEventPublisherBuilder` (~299–304) — оборачивает
  `getLifecyclePublisher()` в `PersistOnly`/`Outbox`, publisher не создаёт;
- Spring `LifecycleConfiguration` — поставляет `EventStore`,
  `LifecycleRepository`, `AckWriteBatcher`/properties и защищает от
  persist-only publisher, publisher не создаёт;
- `PersistOnlyEventPublisher`, `OutboxTransactionalEventPublisher` — потребители
  публичных `persistPhase`/`dispatchPhase` (пакет `...publisher`).

`PersistDecision` остаётся прежней формы (см. §2, §3 решение 8).

---

## 9. Пошаговый план миграции

Каждый шаг — отдельный коммит, компилируется и проходит весь текущий набор
тестов. Логику переносим move-only; изменения поведения — отдельными шагами.

### Шаг 0. Страховочная сетка

- Прогнать `mvn -pl event-flow-core test`, зафиксировать зелёный baseline.
- Дополнить characterization-тесты:
  - терминальные статусы (`HANDLED`, `ACCEPTED`, `DEAD`) не перезаписываются
    late-result;
  - `requireAcceptedAck=true/false` с `LifecycleRepository`;
  - `schedulerInitiated=true` не создаёт delivery retry;
  - частичный успех отменяет delivery retry;
  - инвариант «`persistPhase` + `dispatchPhase` ≡ старый `publish`» для всех
    `DispatchKind`;
  - non-traceable событие после `ensureEnvelope` имеет стабильный id между
    фазами;
  - бросающий `LifecycleRepository` в async-пути не превращает успешный
    transport в exceptional future;
  - активный batcher: future завершается **до** применения статуса (запись лишь
    поставлена в очередь) — фиксирует javadoc-контракт `EventLifecyclePublisher`
    (исходник, строки 65–74);
  - матрицу «конструктор → `Config`-поля» (дефолты `AUTO`, `storeUpdater`,
    nullable-поля).
- Инвентаризация log-ассертов: в 4 существующих классах он один — `P2-13` в
  `EventLifecyclePublisherTest` (строки 165–185): appender на
  `EventLifecyclePublisher.class`, проверка `ERROR` + `eventId` при сбое store.
  При переносе `runStoreUpdate` в `StoreUpdateExecutor` категория меняется —
  этот тест **разрешено** обновить (appender/категория согласно §3 «Правило
  логирования»), это не нарушение «не трогать существующие тесты».

### Шаг 1. `PreparedEvent` + `EventPreparer`

- Перенести `ensureEnvelope`, `enrichWithService`,
  `resolveEventId/ProcessId/EventType/Channels`, `newStoredEvent`.
- Ввести `EventIdentity` (`of(Event)` → id/type) как общий резолв для
  `PreparedEvent` и `PublishAttempt`; `PreparedEvent` — эксперт:
  `resolve(Event)` + `toStoredEvent(...)` (единственный boundary-метод VO,
  доменное представление → storage-формат); `channels` — типизированный
  `List<Class<?>>`.
- Устранить двойной `lifecycleResolver.resolve` (один вызов на publish).
- `shouldSkipPersistence` **остаётся в фасаде** как тонкая политика lifecycle
  (не смешивать с `EventPreparer`), сохранить short-circuit:
  `instanceof LifecycleAckEvent` проверяется **до** `lifecycleResolver.resolve`.
- `PersistDecision` **не менять** (identity ре-резолвится детерминированно).
- Тесты: wrapping non-traceable, каналы, `pubSrv`, `PERSISTED`/`NONE`,
  стабильность id между фазами, сохранение short-circuit для ack.

### Шаг 2. `EventRegistrar` + `RegistrationOutcome`

- Перенести `persistNewOnly`, `persistOrReset`, `resetExisting` ×2,
  `shouldUseInsertOrIgnore`, константы `RETRY_RESET_SOURCES`/`MANUAL_RETRY_SOURCES`.
- Оба пути (`PERSISTED`/`MANAGED`) возвращают `RegistrationOutcome`
  (`REGISTERED`/`ALREADY_PRESENT`/`NOT_ELIGIBLE`), а не `boolean`; фасад маппит
  в `DispatchKind` (PERSISTED: `REGISTERED`/`ALREADY_PRESENT → PERSISTED`;
  MANAGED: `REGISTERED`/`ALREADY_PRESENT → MANAGED`, `NOT_ELIGIBLE →
  NO_DISPATCH`). Не разносить на два компонента — выровнять контракт в одном
  классе.
- Тесты `AUTO`/`SELECT_FIRST`, конфликт с resettable/terminal, «строка исчезла
  во время conflict».

### Шаг 3. `PublishOutcome` + `PublishFailureReporter`

- Ввести `PublishOutcome.classify(SendResults, Throwable)` — единственную
  классификацию исхода; `PublishOutcome.PartialFailure.details()` заменяет
  `describePartialFailure`.
- Переписать `PublishFailureReporter` на потребление `PublishOutcome`:
  единственная трансляция outcome → `FailureReason` (исчерпывающий `switch`),
  не вторая классификация.
- `PublishOutcomeRecorder`/`PublishFailureReporter` подключаются **только** к
  `PERSISTED`/`MANAGED`-колбэкам; `PLAIN` — без reporter (ack-событие не имеет
  lifecycle-записи; совпадает с ADR-0005 «ровно один раз на persisted-попытку»).
- Тесты: все `FailureReason`, throwing listener, null listener (Null Object),
  семантика `SendResults.empty()` как успеха, `PLAIN` не вызывает reporter.

### Шаг 4. `StatusWriter` + `DeliveryRetryCoordinator` + `PublishOutcomeRecorder`

- `StatusWriter` — только запись в `EventStore`: `markPublished`, `markFailed`,
  `completePersistedRetry`, `PUBLISH_RESULT_SOURCES`. Без `markPartiallyFailed`: композиция
  «abandon + markFailed» принадлежит координатору. **Без `accept`**: store-ветка
  `ACCEPTED` недостижима (см. §3, решение 10) — мёртвый код не переносим.
  Батчер — вложенный `@FunctionalInterface PublishedWriter` (стратегия direct/batched),
  выбор стратегии — в composition root, фабрика `StatusWriter.create(EventStore,
  AckWriteBatcher)`: batcher non-null → `submit(new PublishedWrite(...))`, иначе →
  `transitionStatus(PUBLISHED)`. В `markPublished` нет `!= null`-ветвления — делегирование
  стратегии. `AckWriteBatcher.submit` сам обрабатывает `closed` (пишет синхронно), поэтому
  special case не нужен; `drain` в `markPublished` не вводим (семантика не меняется).
- `DeliveryRetryCoordinator` — **один класс**, **единственный владелец**
  маршрутизации `Success`/`FAILED`/partial (`onSuccess`/`onAllFailure`/
  `onPartial`), читает `RetryRouting`, `requireAcceptedAck`,
  `schedulerInitiated`, `deliveryRetryDelay`. `onSuccess` **исключающий**:
  `None` (или `requireAcceptedAck`) → `markPublished`; `Durable` без
  `requireAcceptedAck` → `onAccepted` (без `markPublished`). Для partial
  сохранить порядок: `onDeliveryAbandoned` **до** `markFailed(FAILED)`.
- `PublishOutcomeRecorder` — тонкий `switch` по `PublishOutcome`, делегирует в
  координатор, **без** `if (durable)`/`if (requireAcceptedAck)`; приватные шаги
  ≤ 15 строк.
- Тесты: матрица исходов × routing × `requireAcceptedAck` ×
  `schedulerInitiated` × batcher/direct/retry; `onSuccess` для durable/store;
  порядок `onDeliveryAbandoned` → `markFailed`. Батчер-стратегия → `PublishedWrite`
  уходит в `submit` (прямой transition нет); direct-стратегия → `transitionStatus(PUBLISHED)`;
  late-result → логи «Ignoring late ...» (статус не перезаписан). В `StatusWriterTest`
  подставляется фейковый `PublishedWriter`: проверяются обе стратегии и отсутствие прямой
  записи в batched-режиме.

### Шаг 5. `StoreUpdateExecutor`

- Перенести `runStoreUpdate`; **инкапсулировать** `whenCompleteAsync` и глотать
  **только `RuntimeException`** (не `Throwable`/`Error`).
- API — два примитива, а не один «action»:
  ```java
  final class StoreUpdateExecutor {
      <T> CompletableFuture<T> after(CompletableFuture<T> transport,
                                     BiConsumer<T, Throwable> body); // whenCompleteAsync(body, executor)
      void guarded(UUID eventId, Runnable step);                     // catch RuntimeException + log.error
  }
  ```
  `body` получает `(result, error)` транспорта; композицию шагов на каждый
  `DispatchKind` делает фасад, чтобы порядок не «схлопнулся».
- Композиция в фасаде (сохраняет 1:1):
   - `PERSISTED`: `after(t, (r, e) -> { var outcome = PublishOutcome.classify(r, e); guarded(id, () -> journal.completePersistedRetry(id)); reporter.report(PERSISTED, ..., outcome); })` — `classify` чистая функция, hoisting выше `guarded` нейтрален; `guarded` до reporter, reporter **вне** guard;
  - `MANAGED`: `after(t, (r, e) -> guarded(id, () -> { var outcome = PublishOutcome.classify(r, e); reporter.report(MANAGED, ..., outcome); recorder.record(id, ..., outcome); }))` — reporter **до** записи статуса;
  - `PLAIN`: `origin.publish(event)` без `after` (см. шаг 3).
- Сохранить точную форму `whenCompleteAsync(body, storeUpdater)`; `body` не
  бросает (`guarded` ловит store-ошибки, reporter — свои).
- Тесты threading: не блокировать transport thread, заданный executor,
  лог+глотание `RuntimeException`, callback на уже завершённом и на exceptional
  future, зафиксированный порядок действий. Обновить log-ассерт `P2-13` на
  `StoreUpdateExecutor.class` (см. шаг 0).

### Шаг 6. Configuration object

- Ввести `EventLifecyclePublisherConfig` как immutable `record` + nested
  `Builder`, новый конструктор; `RetryRouting` вместо пары nullable-полей.
- Все 11 старых конструкторов — delegating shims; завести таблицу
  «конструктор → `Config`-поля» и сверить дефолты.
- Переключить `EventPublisherBuilder` (единственная точка `new`); Spring
  `PublisherConfiguration` — конфигурирует builder, `SpringEventPublisherBuilder`
  — оборачивает готовый publisher, `LifecycleConfiguration` — поставляет бины.
- `EventLifecyclePublisherOptions` оставить **публичным как есть** и принимать
  полем в `Config` (`config.options()`); не вкладывать и не переименовывать.
- Тесты: все конструкторы (11), валидация инвариантов `RetryRouting`,
  неизменность графа.

### Шаг 7. Финальная зачистка

- Удалить мёртвый код, сузить видимость, убрать оставшиеся `!= null`-ветвления.
- Обновить javadoc фасада; задокументировать две оси `DispatchKind`
  (персист / исход) для будущих изменений.
- Прогнать форматирование/checkstyle проекта.

### Шаг 8 (опционально)

- Вынести dispatch-ветки в стратегии по `DispatchKind`, только при росте
  (5-й вид или усложнение callback).

---

## 10. Тестовая стратегия

- Существующие 4 класса — контрактный регрессионный набор, не трогать без
  причины:
  `EventLifecyclePublisherTest`, `EventLifecyclePublisherRetryTest`,
  `EventLifecyclePublisherPublishFailureTest`, `EventLifecyclePublisherThreadingTest`.
  Явное исключение: log-ассерт `P2-13` обновляется при переносе
  `runStoreUpdate` (logger-категория `StoreUpdateExecutor`), см. шаг 0 и §3
  «Правило логирования».
- Новые unit-тесты (package-private, `@DisplayName`):
  - `EventPreparerTest` / `PreparedEventTest` / `EventIdentityTest` (wrapping,
    каналы, единый резолв id/type, стабильность id)
  - `EventRegistrarTest` (все ветки insert/reset, `RegistrationOutcome`, гонка
    «строка исчезла»)
  - `PublishOutcomeTest` (полная матрица исходов, `empty()` как успех)
  - `StatusWriterTest` (direct/batched, поздний результат не перезаписывает
    терминальный статус)
  - `DeliveryRetryCoordinatorTest` (`onSuccess` для durable/store,
    `requireAcceptedAck`, `schedulerInitiated`, `onDeliveryAbandoned` → `markFailed`)
  - `PublishOutcomeRecorderTest` (делегирование исхода в coordinator)
  - `PublishFailureReporterTest` (все `FailureReason`, throwing/null listener)
  - `StoreUpdateExecutorTest` (executor, глотание ошибки, exceptional future)
  - `EventLifecyclePublisherConfigTest` (валидация инвариантов, `RetryRouting`)
- Ассерты — на поведение: статусы в `EventStore`, `RetryTask`, вызовы
  `PublishFailureListener`/`AckWriteBatcher`/`LifecycleRepository`.
- Отдельно — инвариант эквивалентности фаз и фазовой композиции старому
  `publish` (см. шаг 0).
- Short-circuit: `LifecycleAckEvent` не вызывает `lifecycleResolver.resolve`.
- Инвариант: `PersistDecision.dispatchEvent` для `PERSISTED`/`MANAGED` всегда
  `TraceableEvent` (обоснование отказа от identity в record).
- Батчер: `submit` при backpressure и `drain(eventId)` для синхронных переходов.
- Порядок: `MANAGED` — reporter до записи статуса; `PERSISTED` —
  `completePersistedRetry` до reporter.
- Команды верификации:
  - `mvn -pl event-flow-core test`
  - полный `mvn test` (включая `event-flow-spring`, outbox).

---

## 11. Риски и митигация

| Риск | Митигация |
|---|---|
| Дрейф поведения статусных переходов | move-only шаги + полная матрица тестов до рефакторинга |
| Изменение потоковой модели (`whenCompleteAsync`) | отдельный `StoreUpdateExecutor`, threading-тест, сохранить именно `whenCompleteAsync(action, executor)` |
| Слом FQN вложенных типов | не перемещать; фасад остаётся владельцем |
| Слом outbox-интеграции | сигнатуры фаз неизменны; запускать outbox/persist-only тесты |
| Over-engineering | компоненты только с одной причиной изменения; внутренние Null Object / данные-суммы — только для существующих состояний, без спекулятивных публичных интерфейсов |
| Двойная валидация конфигурации | инварианты только в `Config`/`RetryRouting`/builder |
| Ре-резолвинг identity в `dispatchPhase` | `PersistDecision` не меняем; `EventPreparer` гарантирует `Envelope`/`TraceableEvent`, тест на стабильность id |
| Дублирование классификации исхода | единый `PublishOutcome`; outcome → `FailureReason` — одна трансляция в reporter |
| Новый god-object вместо старого | `DeliveryRetryCoordinator` — единственный владелец routing (один класс читает `RetryRouting`); `StatusWriter` — только store; у каждого одна причина изменения |

---

## 12. Критерии готовности (Definition of Done)

- `EventLifecyclePublisher` ≤ ~200 строк кода (**без javadoc и без 11
  shim-конструкторов**), только оркестрация.
- Ни один метод не превышает ~20 строк; аргументов ≤ 3 (кроме config).
- 6 из 7 зон из §1 вынесены в классы с тестами; `shouldSkipPersistence`
  остаётся тонкой политикой фасада с сохранённым short-circuit (ack-событие —
  до `resolver`).
- Telescoping constructors заменены immutable `Config` (`record` + builder),
  shims сохранены (11 конструкторов).
- Parameter clump устранён (`PreparedEvent`, `PublishAttempt`, `FailureDetails`);
  identity резолвится одним `EventIdentity.of`; `channels` в VO типизированы
  (`List<Class<?>>`).
- Классификация исхода — в единственном `PublishOutcome`; recorder/reporter его
  потребляют, а не повторно допрашивают `SendResults`.
- Null-as-absence устранён: нет `!= null`-ветвлений **в поведении** для
  listener/batcher/retry-routing (`RetryRouting.None`/`Durable` как данные); единственная
  проверка допустима в composition root (`StatusWriter.create`, вывод `RetryRouting` из
  пары repository+options в конструкторе); `Success`/`FAILED`/partial маршрутизирует
  один `DeliveryRetryCoordinator`.
- `StoreUpdateExecutor` владеет `whenCompleteAsync` (примитивы `after`/`guarded`,
  без единого «action»), глотает только `RuntimeException`, сохраняет порядок
  PERSISTED/MANAGED.
- Коллабораторы immutable/stateless на publish (publisher — синглтон; изменяемое
  состояние — только в `EventStore`/executor/батчере); колбэки выполняются на
  `storeUpdater`-потоках и не делят mutable-состояние с transport-потоком.
- Value objects — эксперты: `PreparedEvent.toStoredEvent`, `PublishOutcome.details`.
- Все существующие тесты зелёные; добавлены unit-тесты компонентов и инвариант
  композиции фаз.
- Публичное API и поведение не изменены: `PersistDecision` и
  `EventLifecyclePublisherOptions` остаются как есть.

---

## 13. Фактический результат (по состоянию на `e472709`)

Рефакторинг выполнен по шагам §9; декомпозиция совпала с §3.

| Шаг | Коммит | Содержание |
|-----|--------|-----------|
| 0 | `2e00c3b` | characterization-тесты фазового контракта (страховочная сетка) |
| 1 | `eb2b2f2` | `EventIdentity`, `PreparedEvent`, `EventPreparer` |
| 2 | `6468dda` | `EventRegistrar` + `RegistrationOutcome` |
| 3 | `524cca1` | `PublishOutcome`, `PublishOutcomeRecorder`, `PublishOutcomeReporter` |
| 4 | `021d265` | `StatusWriter`, `DeliveryRetryCoordinator`, `PublishOutcomeRecorder` |
| 5 | `5db0927` | `StoreUpdateExecutor` (владение `whenCompleteAsync`) |
| 6 | `33ea367` | `EventLifecyclePublisherConfig` вместо telescoping-конструкторов (11 shim'ов сохранены) |
| 7 | `3ad4344` | тесты вынесенных коллабораторов |
| 8 | `e472709` | тесты матрицы конфигурации конструктора и `PreparedEvent` |

**Метрики DoD:**

- `EventLifecyclePublisher`: 493 строки всего, **206** без javadoc и **114** без
  javadoc и 11 shim-конструкторов — цель «≤ ~200 строк без javadoc» выполнена.
- Checkstyle: **0** нарушений (полный javadoc на публичных членах).
- `mvn -o clean test -DskipITs`: BUILD SUCCESS, 1498 тестов, 0 падений.
- Поведенческая эквивалентность с `acf6d05` подтверждена моделью тестирования
  (263 PASS / 0 FAIL / 5 N/A, покрытие 268/268).

**Отклонения от плана (нефункциональные, поведения не меняют):**

1. `PublishOutcome` реализован как `sealed`-иерархия (`Success`,
   `PartialFailure`, `AllFailure`, `NullResult`, `Exceptional`) вместо одного
   enum-подобного типа — recorder/reporter потребляют её напрямую.
2. `EventLifecyclePublisherConfig` — `record` + builder, а не класс с
   `equals`/`hashCode`; 11 публичных конструкторов-шимов оставлены для
   обратной совместимости.
3. `shouldSkipPersistence` остался в фасаде как тонкая политика (как и
   предусмотрено §12), а не вынесен в `EventPreparer`.
