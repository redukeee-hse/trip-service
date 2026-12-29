# Trip Service — Go backend для сервиса поездок

HTTP и gRPC API для создания, получения и завершения поездок, сбора координат
и обработки событий в Kafka (Redpanda). Сервис сам опрашивает водителей молчащих
поездок через Push Service (gRPC). Учебный проект курса «Разработка микросервисов на Go».

**Стек:** Go · Chi · gRPC · Protobuf (`buf`) · Kafka / Redpanda (`franz-go`) · PostgreSQL ·
pgx / pgxpool · Squirrel · goose · OpenAPI · oapi-codegen · log/slog · OpenTelemetry ·
gomock · testcontainers-go · golangci-lint · Docker.

## Что сделано в ЛР4

- **Proto-контракт и кодогенерация:** `contracts/proto/trip/v1/trip_service.proto`
  и `contracts/proto/push/v1/push.proto`. Код генерируется через `buf` (`buf.gen.yaml`,
  плагины `protoc-gen-go` и `protoc-gen-go-grpc` подключены через `go tool`) командой
  `make generate`.
- **gRPC-сервер (`GRPC_ADDR=:9091`):** все 5 методов (`CreateTrip`, `GetTrip`,
  `FinishTrip`, `AddPosition`, `ListPositions`) работают над теми же `usecase`, что и HTTP.
  Единый маппинг ошибок (`internal/grpc/domainerror`), interceptor'ы (`Logging → Metrics → Recover`),
  `otelgrpc`, `grpc_health_v1`, `reflection` и `GracefulStop` в общем `SHUTDOWN_TIMEOUT`.
- **Перевод Push Service на gRPC (`internal/gateway/push`):** HTTP-реализация заменена
  на gRPC-клиент (`PUSH_GRPC_ADDR`); интерфейс в `worker/positions` и `usecase` не менялись.
- **Kafka Producer (`trip.events.v1`):** при завершении поездки публикуется JSON-событие
  `TripCompletedEvent` с ключом `trip_id` и заголовками `event_type`, `event_id`, `content-type`.
- **Kafka Consumer (`trip.commands.v1`) + Inbox + DLQ (`trip.commands.v1.dlq`):**
  миграция `processed_commands`, ручной коммит оффсетов (at-least-once), независимая
  обработка партиций, идемпотентное создание поездки в одной транзакции и отправка
  необработанных сообщений в DLQ с диагностическими заголовками.
- **Сквозная трассировка (ЛР4\*):** W3C `traceparent` пробрасывается через gRPC-метаданные
  (`otelgrpc`) и заголовки сообщений Kafka (`InjectTrace` / `ExtractTrace`).

## gRPC и события (ЛР4)

### Методы gRPC (`tripgo.trip.v1.TripService`)

| Метод | Назначение |
|---|---|
| `CreateTrip` | создание поездки |
| `GetTrip` | получение поездки по `trip_id` |
| `FinishTrip` | завершение активной поездки + публикация `TripCompletedEvent` |
| `AddPosition` | сохранение координаты активной поездки |
| `ListPositions` | получение маршрута поездки |
| `WatchTripPositions` | *(★)* server-streaming новых координат активной поездки (`internal/infra/positionstream`, закрывается при `FinishTrip` и graceful shutdown) |

### Маппинг ошибок (`internal/grpc/domainerror`)

| Доменная ошибка | gRPC-код | HTTP-код |
|---|---|---|
| `*trip.ValidationError` / невалидный запрос | `INVALID_ARGUMENT` | `400` |
| `trip.ErrTripNotFound` | `NOT_FOUND` | `404` |
| `trip.ErrTripCompleted` | `FAILED_PRECONDITION` | `409` |
| `trip.ErrDriverBusy`, `ErrIdempotencyConflict` | `ALREADY_EXISTS` | `409` |
| Прочие / ошибки БД (без деталей наружу) | `INTERNAL` | `500` |

### Топики Kafka, ключи и заголовки

| Топик | Направление | Сообщение | Ключ | Заголовки |
|---|---|---|---|---|
| `trip.events.v1` | Producer | `TripCompletedEvent` (JSON) | `trip_id` | `event_type=trip.completed`, `event_id`, `content-type=application/json`, `traceparent` |
| `trip.commands.v1` | Consumer (`trip-service`) | `CreateTripCommand` (JSON) | `driver_id` | `content-type=application/json`, `traceparent` |
| `trip.commands.v1.dlq` | Producer (DLQ) | исходное тело | исходный ключ | исходные + `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

### Схема обработки команды в Consumer (`internal/consumer/tripcommands`)

1. Парсинг JSON и проверка обязательных полей (`command_id`, `user_id`, `driver_id`, `start_point`, `end_point`).
   При ошибке → отправка в `trip.commands.v1.dlq` (`reason=invalid_payload`), метрика `result=dlq`, лог `Error`, **коммит оффсета**.
2. Одна транзакция БД (`TxManager.Do`):
   - `CommandProcessed(command_id)` — если команда уже в `processed_commands`, транзакция завершается с `duplicate`, поездка не создаётся, метрика `result=duplicate`, **коммит оффсета**;
   - `createTrip.Execute(...)` — создание поездки;
   - `RecordCommand(command_id, trip_id)` (`INSERT ... ON CONFLICT DO NOTHING`) — при гонке откатывает транзакцию и также считается `duplicate`.
3. При ошибке создания (например, `ErrDriverBusy` для нового `command_id` или сбое валидации) → отправка в DLQ (`reason=create_trip_failed`), метрика `result=dlq`, лог `Error`, **коммит оффсета**.
4. Если даже запись в DLQ не удалась → `Handle` возвращает ошибку, оффсет **не коммитится**, чтобы сообщение не потерялось.

### Где может потеряться событие `TripCompletedEvent`

Публикация в `trip.events.v1` выполняется в `usecase/trip/finish` **после** коммита транзакции в PostgreSQL.
Если в момент между коммитом в БД и отправкой в Kafka упадёт брокер, моргнёт сеть или процесс получит `SIGKILL`, то поездка в БД уже останется в статусе `completed` (клиент получит `200`/`OK`), а событие `TripCompletedEvent` **потеряется** (в лог уйдёт `Error`, вырастет `tripgo.events.published{result="error"}`).
Надёжно эту проблему закрывает паттерн **Transactional Outbox** (ЛР5, вариант A), где событие пишется в таблицу `outbox_events` в той же транзакции БД.

### Проверка ЛР4

```bash
make generate && make lint && make test
tripgoctl environment start && make migrate && make run

grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"trip_id":"'$TRIP_ID'"}' localhost:9091 tripgo.trip.v1.TripService/GetTrip
grpcurl -plaintext -d '{"trip_id":"'$TRIP_ID'"}' localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
```

## Что сделано в ЛР3

- миграции: колонка `trips.last_position_at` и таблица `trip_positions`,
  отдельной миграцией — индекс под выборку поездок для опроса;
- ручки `POST` и `GET /api/v1/trips/{tripId}/positions`: точка сохраняется и
  `last_position_at` сдвигается в одной транзакции, опоздавшая точка поездку не
  «состаривает»;
- фоновый опрос: сканер по тикеру, ограниченная очередь с дедупликацией,
  фиксированный пул воркеров, гейтвей в Push Service по HTTP — см.
  [Опрос устаревших поездок](#опрос-устаревших-поездок);
- метрики пула и сканера, span link от воркера к обходу сканера;
- тесты на конкурентность с `-race` и `goleak`, тикер и время подменяемы.

## Что сделано в ЛР2

Снаружи сервис не изменился: те же ручки, тот же контракт, новых миграций нет.
Изменилось устройство:

- код разложен по слоям `domain` → `usecase` → `http` / `repository` + `infra`,
  все зависимости собираются в `internal/container`;
- переходы статусов и валидация — методы доменной поездки, доменные ошибки
  объявлены в домене, перевод ошибки в HTTP-ответ — в одном месте
  (`internal/http/domainerror`);
- `golangci-lint` с конфигом курса и `depguard`, который проверяет правила слоёв;
- тесты: домен, usecase на `gomock`, хендлеры через `httptest`, маппинг ошибок,
  middleware, интеграционные тесты репозитория на реальном PostgreSQL;
- структурные логи `slog` с `trace_id`/`span_id`, трейсы и метрики через
  OpenTelemetry, middleware `Recover → Tracing → Logging → Metrics`.

## Требования

- Go 1.26+
- `tripgoctl` — поднимает PostgreSQL и стек observability (коллектор, Jaeger,
  Prometheus, Grafana)
- Docker — для интеграционных тестов (`testcontainers-go`)
- `golangci-lint` v2 — для `make lint`
- `psql` — не обязательно, нужен только для `make db`

Инструменты `oapi-codegen`, `goose` и `mockgen` подключены в `go.mod` через
`go tool`, ставить их глобально не нужно.

## Запуск

```bash
tripgoctl cluster start        # один раз на машине
tripgoctl environment start    # PostgreSQL + коллектор, Jaeger, Prometheus, Grafana; генерирует .env
tripgoctl connect              # адреса Jaeger, Grafana, Prometheus
make migrate                   # накатить миграции
make run                       # собрать и запустить сервис
```

Состав окружения задаёт `environment.toml` (`lab = 3`, компоненты `postgres`,
`observability` и `push` — заглушка Push Service). `tripgoctl environment start`
создаёт `.env` с адресами БД, коллектора и Push Service. `Makefile` и сам сервис читают его автоматически. Без `.env` все
переменные можно передать через окружение.

## Команды Makefile

| Команда | Что делает |
|---|---|
| `make generate` | вся кодогенерация: `internal/generated/api.gen.go` из OpenAPI и моки `mocks_test.go` (`go generate ./...`) |
| `make run` | собирает `bin/trip-service` и запускает |
| `make test` | все unit-тесты с `-race`; в конце печатает покрытие `usecase` + `domain` и всего проекта |
| `make test-integration` | интеграционные тесты репозитория (`-tags=integration`, нужен Docker) |
| `make lint` | `golangci-lint run ./...` по `.golangci.yml` |
| `make mutation` | мутационное тестирование `domain` и `usecase` (gremlins, go-mutesting; ставятся в `bin/`) |
| `make migrate` | применяет все миграции |
| `make migrate-down` | откатывает все миграции |
| `make migrate-status` | показывает, какие миграции применены |
| `make db` | открывает `psql` к базе из `DATABASE_URL` |
| `make docker-build` | собирает Docker-образ `trip-service:local` |
| `make docker-run` | запускает образ рядом с окружением из `tripgoctl` |

## Архитектура

### Слои

```
                        cmd/trip-service/main.go
                     конфиг → container.New → запуск → сигнал
                                     │
                          internal/container            создаёт всё и связывает
          ┌──────────────┬───────────┴───────┬──────────────────┐
          ▼              ▼                   ▼                  ▼
   internal/http   internal/usecase   internal/repository   internal/infra
   (транспорт)     (сценарии)         (SQL)                 (pgxpool, tx, OTel, slog)
          │              │                   │
          │              ▼                   │
          └──────▶ internal/domain ◀─────────┘
                   (поездка, правила, ошибки)
```

Стрелки — направление `import`. Зависимости направлены **внутрь**:

| Слой | Что делает | Что знает |
|---|---|---|
| `domain/trip` | сущность `Trip`, статусы, переход `Finish`, `Validate`, доменные ошибки | только стандартную библиотеку и `uuid` |
| `usecase/trip/{create,get,finish}` | сценарий: транзакция, загрузка, вызов доменного метода, сохранение, бизнес-лог и счётчик | `domain` и **свои** интерфейсы из `contract.go` |
| `http/trip/{create,get,finish}` | разбор запроса, вызов usecase, ответ | `domain`, свой интерфейс usecase, `generated` |
| `http/domainerror` | единственное место «ошибка → `Problem`» | `domain`, ошибки usecase |
| `repository/trip` | SQL на squirrel, перевод ошибок Postgres в доменные | `domain`, `pgx` |
| `worker/positions` | сканер, очередь, пул воркеров, их запуск и остановка | `domain`, свои интерфейсы из `contract.go`, ошибки гейтвея |
| `gateway/push` | HTTP-клиент Push Service: запрос, коды ответа, таймаут | внешние библиотеки |
| `infra/postgres`, `infra/telemetry` | пул, менеджер транзакций, OTel SDK, логгер, метрики | внешние библиотеки |
| `container` | создаёт конкретные реализации и передаёт их в конструкторы | всё |

Во время работы вызовы идут `http → usecase → repository`, а импорты — нет:
хендлер не импортирует пакет usecase, usecase не импортирует репозиторий.
Каждый объявляет интерфейс того, что ему нужно, а конкретный объект ему
передаёт `container`.

Правила импортов проверяет `depguard` в `.golangci.yml` (п. 4.2 ТЗ):

| Пакет | Нельзя импортировать |
|---|---|
| `internal/domain` | `net/http`, `chi`, `pgx`, `squirrel`, `otel` |
| `internal/usecase` | `net/http`, `chi`, `pgx`, `squirrel`, `internal/generated` |
| `internal/http/*` | `internal/repository/*`, `internal/infra/*` |

Проверка вручную: `go list -deps ./internal/domain/... | grep -E 'jackc/pgx|go-chi|net/http'` — пусто.

### Где объявлены интерфейсы и почему там

Интерфейсы объявляет **потребитель**, в `contract.go` своего пакета, с
маленькой буквы:

- `usecase/trip/create/contract.go` — `tripRepository`, `idempotencyRepository`,
  `txManager`, `tripMetrics`;
- `usecase/trip/finish/contract.go` — `tripRepository`, `txManager`, `tripMetrics`;
- `usecase/trip/get/contract.go` — `tripRepository` с одним методом `GetByID`;
- `http/trip/*/contract.go` — интерфейс своего usecase с одним методом `Execute`;
- `repository/trip/contract.go` — `executorProvider` (откуда взять пул или транзакцию).

Почему у потребителя:

- **зависимость идёт внутрь.** Usecase сам формулирует, что ему нужно, и не
  импортирует репозиторий. `*triprepo.Repository` подходит под интерфейс
  неявно, проверяет это компилятор в `container`;
- **интерфейсы узкие.** `get` видит один метод репозитория, а не все шесть —
  такой интерфейс проще мокать и он точно описывает зависимость;
- **моки рядом с кодом.** `mockgen` генерирует `mocks_test.go` из `contract.go`
  (`//go:generate`), отдельного пакета `mocks/` нет.

**Что изменится с вторым транспортом (ЛР4, gRPC).** Появится пакет
`internal/grpc/trip/{create,get,finish}` со своими `contract.go` и маппингом
ошибок в gRPC-коды в одном месте (аналог `domainerror`). `domain`, `usecase` и
`repository` не меняются, в `container` добавится сборка gRPC-сервера из тех же
usecase.

### Ошибки

- доменные ошибки — в `domain/trip/errors.go`: `ErrTripNotFound`, `ErrDriverBusy`,
  `ErrTripCompleted` и тип `ValidationError{Field, Reason}` для ошибок валидации;
- `ErrIdempotencyConflict` объявлен в `usecase/trip/create`: это правило
  протокола повторных запросов, а не правило поездки, и проверяет его только
  этот usecase;
- репозиторий переводит `pgx.ErrNoRows` и нарушение `trips_driver_active_uniq`
  в доменные ошибки, остальное оборачивает `fmt.Errorf("...: %w", err)`;
- `http/domainerror.Problem(err)` — единственный `switch` по `errors.Is` /
  `errors.As`. Неизвестная ошибка → `500 internal_error` без деталей: текст
  ошибки БД уходит только в лог и в спан.

### Отступления от раскладки ТЗ

- `cmd/trip-service/` вместо `cmd/service/` — так требует `conventions.md`
  (раздел 8) с ЛР1, Dockerfile и Makefile уже на него завязаны;
- нет `internal/model/`: между слоями ходит доменная `trip.Trip`, отдельной
  модели без поведения не понадобилось;
- в `internal/http/` кроме ручек и `domainerror` есть вспомогательные пакеты:
  `router` (адаптер к единому `ServerInterface` из oapi-codegen — он делегирует
  каждый метод своей ручке), `response` (запись JSON и problem+json), `tripapi`
  (общий для трёх ручек перевод `trip.Trip` → `api.Trip`), `health`
  (`/health`, `/ready`), `requesterror` (передаёт текст ошибки 500 из ответа в
  запись лога), `middleware`.

## Опрос устаревших поездок

Если по активной поездке долго нет координат, сервис просит телефон водителя
прислать координату: отправляет в Push Service команду `REQUEST_POSITION`.

```
          каждые POSITION_CHECK_INTERVAL
 ┌────────┐   ListStale   ┌──────────┐
 │ сканер │ ────────────▶ │ Postgres │  активные, молчат дольше POSITION_STALE_AFTER,
 └───┬────┘               └──────────┘  самые давние первыми
     │ Enqueue (не ждёт)
     ▼
 ┌──────────────────────────────┐      POST /positions
 │ приоритетная очередь (куча)  │ ◀──── Cancel(tripId): координата пришла,
 │ на POSITION_QUEUE_SIZE задач │       задача удаляется из очереди
 │ первой — дольше всех молчит  │
 └───┬──────────────────────────┘
     │ берут сами
     ▼
 ┌──────────────────────────────┐  RequestPosition   ┌──────────────┐
 │ POSITION_WORKERS воркеров    │ ─────────────────▶ │ Push Service │
 └──────────────────────────────┘  таймаут PUSH_REQUEST_TIMEOUT    └──────────────┘
```

Код — `internal/worker/positions` (сканер, очередь, пул, `Service` для запуска и
остановки) и `internal/gateway/push`.

### Как это работает

- **Сканер** — одна горутина с тикером. На каждом тике читает порциями по
  `POSITION_SCAN_BATCH_SIZE` активные поездки, у которых
  `COALESCE(last_position_at, started_at)` раньше `now − POSITION_STALE_AFTER`,
  самые давние первыми. Следующая порция продолжается строго после последней
  прочитанной строки по ключу `(время, id)`, без `OFFSET`: время у поездок
  совпадает, и без `id` строки на границе порций терялись бы или читались дважды.
  Первый `dropped` останавливает обход — дальше читать бессмысленно, а следующий
  тик начинается снова с первой порции. Граница считается по часам сервиса, сравнение —
  в SQL. Состояние поездок в памяти не хранится, поэтому после рестарта опрос
  продолжается сам. Тики не накладываются: обход идёт в той же горутине, что
  читает тикер, а `time.Ticker` выбрасывает непрочитанные тики.
- **Очередь** — приоритетная, на `container/heap`: первой отдаётся поездка, которая
  молчит дольше всех, на каком бы тике она ни попала в очередь. Всё состояние —
  куча, «в очереди» и «в обработке» — под одним mutex, поэтому поездка не попадёт
  в очередь дважды. Если очередь полна, новая поездка вытесняет самую свежую,
  когда молчит дольше неё; иначе дропается сама. Координата удаляет задачу из
  очереди (`heap.Remove`).
- **Воркеры** живут всё время работы сервиса и берут задачи через `Take`: если
  очередь пуста, воркер ждёт сигнала в `select`, без `Sleep` и без холостого
  цикла. Горутину на задачу не создаём: при 100 000 молчащих поездок это 100 000
  одновременных запросов в Push Service, а пул ограничивает их числом воркеров.
- **Повторный пуш.** Очередь хранит время следующего допустимого запроса по
  поездке. Пауза `POSITION_CHECK_INTERVAL` отсчитывается с начала вызова Push
  Service. Перед отправкой воркер перепроверяет в БД статус и время последней
  активности поездки.

### Когда очередь заполнена

Сканер не ждёт свободного места: постановка неблокирующая. Если новая поездка
молчит дольше самой свежей в очереди, она занимает её место, а вытесненная идёт
в `dropped`. Иначе не ставится сама новая. В обоих случаях растёт
`tripgo.stale_checks{result="dropped"}` и пишется `Warn`. Дропнутая поездка не
теряется: координат по ней всё ещё нет, и она попадёт в выборку на следующем тике. Медленный Push Service замедляет только воркеров —
сканер продолжает тикать, HTTP-ручки отвечают как обычно.

### Параметры

| Переменная | По умолчанию | Что задаёт |
|---|---|---|
| `POSITION_CHECK_INTERVAL` | `30s` | период тикера сканера = пауза между повторными пушами |
| `POSITION_STALE_AFTER` | `60s` | сколько без координат считается «давно» |
| `POSITION_WORKERS` | `4` | число воркеров |
| `POSITION_QUEUE_SIZE` | `100` | ёмкость очереди |
| `POSITION_SCAN_BATCH_SIZE` | `100` | строк в одной порции выборки |
| `PUSH_HTTP_URL` | — | **обязательная**, адрес Push Service (пишет `tripgoctl` в `.env`) |
| `PUSH_REQUEST_TIMEOUT` | `1s` | таймаут одного вызова Push Service |

### Остановка

По `SIGTERM` в пределах общего `SHUTDOWN_TIMEOUT`:

1. HTTP-сервер перестаёт принимать запросы и дожидается текущих;
2. сканер останавливается, и `Stop` ждёт конца текущего обхода;
3. очередь закрывается, воркеры дорабатывают то, что в ней осталось; если не
   успели до дедлайна — их контекст отменяется, текущие вызовы прерываются;
4. закрываются HTTP-клиент Push Service, телеметрия и пул БД.

Если закрыть очередь раньше сканера, поездки его последнего обхода уйдут в
`dropped`; если закрыть пул БД раньше воркеров и HTTP-сервера, их запросы
останутся без соединений. Фоновые компоненты запускаются не от контекста
сигнала: тот отменяется сразу по `SIGTERM`, и порядок остановки сломался бы.

### Упрощения

Выборка идёт порциями, очередь — приоритетная. Интервал тикера и минимальная
пауза между пушами задаются одним параметром `POSITION_CHECK_INTERVAL`.

## Тесты

```bash
make test               # unit, с -race, печатает покрытие
make test-integration   # репозиторий на реальном PostgreSQL (нужен Docker)
```

Покрытие `internal/usecase/...` + `internal/domain/...` — **100%**.

| Что | Чем | Где |
|---|---|---|
| `Finish`, `Validate` | table-driven, без моков | `domain/trip/trip_test.go` |
| usecase | `gomock` на репозитории, `txManager`, счётчики | `usecase/trip/*/usecase_test.go` |
| маппинг ошибок в `Problem` | table-driven | `http/domainerror/domainerror_test.go` |
| хендлеры | `httptest` + мок usecase | `http/trip/*/handler_test.go`, `http/router` |
| middleware, логгер, OTel | `httptest`, `tracetest`, `ManualReader` | `http/middleware`, `infra/telemetry` |
| репозиторий | testcontainers-go, `postgres:16-alpine`, миграции из `migrations/` | `repository/trip/*_integration_test.go` |
| гейтвей Push Service | `httptest.Server`: контракт, коды, таймаут, переиспользование соединения, трейсинг | `gateway/push/client_test.go` |
| очередь, пул, сканер, остановка | фейки, управляемый тикер, без `time.Sleep`; `-race`, `goleak` | `worker/positions/*_test.go` |

Обязательные сценарии ТЗ:

| # | Сценарий | Тест |
|---|---|---|
| 1 | создание поездки — успех | `create.TestExecute_CreatesTrip`, `create` handler |
| 2 | водитель занят → `ErrDriverBusy` → `409` | `create.TestExecute_DependencyErrors`, `domainerror`, `TestRepository_Create_DriverBusy` |
| 3 | завершение активной — успех | `finish.TestUsecase_Execute_Success` |
| 4 | завершение завершённой → `ErrTripCompleted` → `409` | `finish.TestUsecase_Execute_Errors`, `domainerror` |
| 5 | получение несуществующей → `ErrTripNotFound` → `404` | `get` usecase и handler, `domainerror` |
| 6 | невалидное тело → `400 invalid_request` | `create` handler, `create.TestExecute_ValidationError` |
| 7 | ошибка репозитория → `500` без деталей | `domainerror`, handler, `middleware` |
| 8 | `INSERT` в двух таблицах откатывается целиком | `TestTransaction_RollbackBothTables` |

Обязательные сценарии ЛР3:

| # | Сценарий | Тест |
|---|---|---|
| 1 | выборка: свежая и завершённая не попадают, без координат — попадает | `TestListStale` |
| 2 | поездка в очереди повторным тиком не добавляется | `TestQueue_Duplicate`, `TestScanner_DuplicateOnNextTick` |
| 3 | координата между постановкой и обработкой отменяет отправку | `TestPool_CancelledTaskSkipped`, `TestPriority_CancelRemoves` |
| 4 | переполнение даёт `dropped`, а не блокировку сканера | `TestQueue_OverflowDrops`, `TestScanner_DropsWhenFull` |
| 5 | N задач обрабатываются `POSITION_WORKERS` воркерами | `TestPool_ProcessesWithFixedWorkers` |
| 6 | по отмене контекста горутин не остаётся | `TestPool_StopsOnContextCancel`, `TestService_*`, `goleak` |
| 7 | ошибка Push Service не роняет воркер | `TestPool_ErrorDoesNotStopWorker` |
| 8 | координата обновляет `last_position_at` и откатывается при ошибке | `TestTouchLastPosition_OnlyMovesForward`, `addposition.TestExecute_Errors` |

Задания со звёздочкой: порции — `scanner_batch_test.go` и
`TestListStale_Keyset`; приоритетная очередь — `priority_test.go` (порядок,
вытеснение, отмена, ожидание воркера, пробуждение по `Close`).

Интеграционные тесты отделены тегом `//go:build integration`, каждый готовит и
убирает свои данные и проходит при `-count=2`.

### Мутационное тестирование

```bash
make mutation   # gremlins и go-mutesting по internal/domain и internal/usecase
```

Покрытие показывает, какие строки выполнялись, мутационное тестирование — поймают
ли тесты ошибку в них. Инструмент вносит в код одну правку (переворачивает
условие, меняет константу, удаляет вызов) и прогоняет тесты: упали — мутант
убит, зелёные — выжил.

Используются два инструмента: `gremlins` меняет условия и арифметику,
`go-mutesting` ещё и удаляет инструкции — так нашлись выжившие.

| Инструмент | Пакет | До: убито / выжило | После: убито / выжило |
|---|---|---|---|
| gremlins (все мутаторы) | `domain` | 27 / 0, не покрыто 4 | 28 / 0, не покрыто 4 |
| gremlins (все мутаторы) | `usecase` | 18 / 0, тайм-аут 1, не покрыто 1 | 19 / 0, не покрыто 1 |
| go-mutesting | `domain` | 33 / 0 | 34 / 0 |
| go-mutesting | `usecase` | 31 / **2** | 30 / 0 |

«После» снято на текущем коде: после правок по ревью (конструктор `trip.New`
вместо ручного заполнения полей в usecase) число мутантов в пакетах немного
изменилось, выживших по-прежнему нет.

Разбор:

- **Выжили 2 мутанта — удалён вызов бизнес-лога** `trip created` в `create` и
  `trip completed` в `finish`. Тесты передавали `slog.DiscardHandler`, поэтому
  пропажу записи никто не замечал. Лог бизнес-события — требование ТЗ (п. 6.1),
  поэтому мутанты закрыты тестами: `log_test.go` в обоих пакетах пишет лог в
  буфер и проверяет `msg`, `level`, `trip_id`, отсутствие id пользователя и
  водителя, и что повтор по ключу и ошибка событие не пишут.
- **«Не покрыто» у gremlins — 5 мутантов в константах:** `minLatitude = -90.0`,
  `minLongitude = -180.0` (по два мутатора на каждую) и `idempotencyKeyTTL = 24 * time.Hour`.
  gremlins считает покрытие по профилю `go test -cover`, а объявления констант в
  нём не бывает, поэтому такие мутанты он не запускает. Проверены вручную: замена
  `-90` → `90` и `-90` → `-89` ломает граничные тесты `Validate`, замена
  `24 * time.Hour` → `24 / time.Hour` или `24 + time.Hour` ломает тесты usecase
  (TTL сверяется в моке `ClaimIdempotencyKey`). То есть они убиваются, это
  ограничение инструмента, а не дыра в тестах.
- **Тайм-аут 1 в отчёте «до»** — мутант `idempotencyKey != nil` → `== nil` в
  `create`: разыменование nil-указателя под нагрузкой не уложилось в лимит.
  Тайм-аут gremlins засчитывает как обнаруженный мутант; при `--workers 2` он
  стабильно убивается.

## Observability

Сервис отдаёт три сигнала. Метрики и трейсы уходят по OTLP в коллектор, тот
раскладывает их по Jaeger и Prometheus; в коде сервиса этих имён нет — только
OpenTelemetry. Логи пишутся в stdout.

### Логи

`log/slog`, JSON, stdout, уровень из `LOG_LEVEL`. Логгер создаётся в
`container` и передаётся зависимостью, `slog.Default()` в коде нет. В каждой
записи есть `service`, `trace_id` и `span_id`. Если запись сделана внутри
спана, это его идентификаторы — по ним запись находится в Jaeger; вне запроса
(`server started`, `server stopped`, ошибки экспорта телеметрии) поля пустые.

```json
{"level":"INFO","msg":"request handled","trace_id":"aaf5c1da9f7a246009870b03ff9de24f","span_id":"ba41172c932d7eb1","service":"trip-service","method":"POST","route":"/api/v1/trips","status":201,"duration_ms":6}
```

- middleware `Logging` пишет одну запись на запрос, когда ответ готов: метод,
  **шаблон** маршрута, статус, длительность. Тела не логируются;
- уровень `Info` для `2xx` и `4xx`, `Error` для `5xx` — тогда в записи есть
  поле `error` с текстом внутренней ошибки (клиент её не видит);
- в `status` — код, который на самом деле получил клиент: первый финальный
  `WriteHeader` (или 200 при `Write` без него), повторные вызовы его не меняют;
- если ответ не удалось записать (клиент оборвал соединение), в записи есть
  `write_error`, уровень `Warn`;
- бизнес-события `trip created` и `trip completed` пишут usecase, только с
  `trip_id`;
- при панике итоговая запись тоже пишется: `Error`, `status: 500`,
  `error: panic`; отдельно `Recover` пишет `panic recovered` со стектрейсом —
  обе записи с тем же `trace_id`, что и спан запроса.

**Как `trace_id` попадает в лог.** `Tracing` создаёт спан и кладёт его в
`context` запроса. Дальше этот `ctx` идёт в `Logging`, хендлер и usecase, а
логгер вызывается через `InfoContext(ctx, ...)` / `LogAttrs(ctx, ...)`. Обёртка
`traceHandler` в `infra/telemetry/logger.go` достаёт спан из `ctx` и добавляет
`trace_id` и `span_id` в запись.

### Трейсы

- `infra/telemetry.Setup`: ресурс (`service.name`, `service.version`,
  `service.namespace=tripgo`, `deployment.environment=local`), экспорт по OTLP
  (`grpc` или `http/protobuf`), сэмплер из `OTEL_TRACES_SAMPLER`, пропагатор W3C
  `traceparent`;
- `Tracing` (`otelhttp`) — корневой спан на запрос с именем
  `{method} {http.route}`, например `POST /api/v1/trips`, и атрибутом `http.route`;
- каждый запрос в БД — дочерний спан (`otelpgx` на уровне пула, репозиторий о
  телеметрии не знает) с `db.operation.name` и `db.collection.name`;
- ошибка помечает спан `codes.Error` и пишет `error.type`: для `500` —
  `internal_error` и событие с текстом ошибки, для БД — SQLSTATE (`23505` при
  занятом водителе), для паники — `panic`.

- вызов Push Service — отдельный клиентский спан `push.RequestPosition`
  (`otelhttp` в транспорте гейтвея), контекст уходит соседу в `traceparent`;
- обход сканера — спан `positions.scan`, обработка задачи воркером —
  `positions.request` со своим корнем и **span link** на обход: задача ждёт в
  очереди дольше, чем длится обход, поэтому дочерним спаном её не сделать.

Трейс создания поездки в Jaeger:

```
POST /api/v1/trips
├── BEGIN
├── INSERT  trips
├── INSERT  trip_status_history
└── COMMIT
```

### Метрики

| Метрика | Тип | Лейблы | Где пишется |
|---|---|---|---|
| `http.server.request.duration` | histogram, с | `http.request.method`, `http.route`, `http.response.status_code` | middleware `Metrics` |
| `http.server.active_requests` | up-down counter | `http.request.method`, `http.route` | middleware `Metrics` |
| `db.client.operation.duration` | histogram, с | `db.operation.name`, `db.collection.name`, `error.type` | `infra/postgres` (трейсер пула) |
| `tripgo.trips.created` | counter | — | usecase `create` |
| `tripgo.trips.completed` | counter | — | usecase `finish` |
| `tripgo.trips.active` | gauge | — | `infra/telemetry`, значение из БД (`CountActive`) в момент сбора |
| `tripgo.positions.saved` | counter | — | usecase `addposition`, после коммита |
| `tripgo.stale_checks` | counter | `result` = `queued` \| `duplicate` \| `dropped` | сканер, на каждую поездку тика |
| `tripgo.stale_checks.rows_read` | histogram | — | сканер, сколько строк прочитано за тик |
| `tripgo.position_requests.queue.size` | gauge | — | длина очереди в момент сбора |
| `tripgo.position_requests.workers.active` | up-down counter | — | воркер, на время обработки задачи |
| `tripgo.position_requests` | counter | `result` = `success` \| `error` \| `cancelled` | воркер |
| `tripgo.position_requests.duration` | histogram, с | `result` | воркер, длительность вызова Push Service |

В Prometheus имена с подчёркиваниями: `http_server_request_duration_seconds`,
`tripgo_trips_created_total` и т. д.

В `http.route` — только шаблон (`/api/v1/trips/{tripId}`). С подставленным
`tripId` на каждую поездку заводилась бы своя временная серия: число серий
росло бы без ограничений, а метрика перестала бы агрегироваться по ручке.
Неизвестный маршрут пишется как `unknown`, нестандартный метод — `_OTHER`.

Отдельных счётчиков бизнес-ошибок нет: `driver_busy` и `trip_not_found` видны
по `http.response.status_code`.

`tripgo.trips.active` — observable gauge: SDK при каждом сборе метрик
спрашивает у БД `count(*)` активных поездок. Up-down counter (+1 при создании,
−1 при завершении) жил бы в памяти одной копии сервиса: обнулялся бы при
рестарте и не видел бы поездок, созданных другими копиями. Если БД не ответила,
точка за интервал пропускается (а не отдаётся 0) и пишется `Warn`.

### Middleware

```
Recover → Tracing → Logging → Metrics → роутер
```

`Logging` стоит внутри `Tracing`, поэтому в его записи уже есть `trace_id`.
`Tracing` и `Metrics` узнают шаблон маршрута до роутера через
`chi.Routes.Find`.

**Паника.** `recover()` вызывается в одном месте — в `Recover`, и панику он
дальше не пробрасывает: логирует со стектрейсом, отвечает `500 internal_error`,
процесс не падает. Внутренние middleware панику не перехватывают, а замечают по
флагу в `defer` (`next.ServeHTTP` не вернулся) и дописывают свою часть
телеметрии, пока паника поднимается к `Recover`: `Tracing` помечает спан
`codes.Error` и `error.type=panic`, `Logging` пишет итоговую запись со статусом
500, `Metrics` кладёт запрос в гистограмму как 500. `Recover` стоит снаружи
`Tracing` и спана не видит, поэтому `Tracing` оставляет ему контекст со спаном
через ячейку в `ctx`, и `panic recovered` уходит с `trace_id` запроса.
`http.ErrAbortHandler` — штатное прерывание ответа: его `Recover` гасит без 500
и без стектрейса.

### Если коллектор недоступен

Экспорт асинхронный: SDK копит спаны и метрики и отправляет пачками в фоне.
Неудачная отправка пишется в лог как `Warn` `telemetry export failed`, запросы
обслуживаются как обычно. При остановке сервис пытается дописать телеметрию,
но не дольше `SHUTDOWN_TIMEOUT`.

### Как проверить

```bash
tripgoctl environment start && make run
curl -sS -X POST localhost:8080/api/v1/trips -H 'content-type: application/json' -d @trip.json -i
```

- Jaeger (адрес из `tripgoctl connect`): сервис `trip-service`, операция
  `POST /api/v1/trips` — внутри спаны `INSERT` в `trips` и `trip_status_history`;
- `trace_id` из записи `request handled` → поиск по Trace ID в Jaeger;
- Grafana → Explore → Prometheus: `http_server_request_duration_seconds_count`,
  `tripgo_trips_created_total`. Метрики приходят раз в `OTEL_METRIC_EXPORT_INTERVAL`;
- остановить коллектор — сервис продолжает отвечать, в логе `telemetry export failed`.

## Docker

```bash
tripgoctl environment start
make migrate
make docker-build
make docker-run
curl localhost:8080/ready
```

`deploy/Dockerfile` — многостадийная сборка. Первая стадия (`golang:1.26`)
собирает бинарь, во вторую (`gcr.io/distroless/static-debian12:nonroot`)
копируется только он: в итоговом образе нет исходников, Go и кеша сборки.
Бинарь собран с `CGO_ENABLED=0`, поэтому ему не нужна libc. Процесс работает
от пользователя `nonroot` (UID 65532), не от root. `.dockerignore` не пускает в
сборку `.git`, `.env`, тесты и локальные файлы.

Контейнер запускается с `--network host`, чтобы достучаться до PostgreSQL и
коллектора, которые `tripgoctl` пробрасывает на `localhost`. Переменные берутся
из `.env`.

## Переменные окружения

Полный список с значениями по умолчанию — в `.env.example`.

| Переменная | По умолчанию | Описание |
|---|---|---|
| `HTTP_ADDR` | `:8080` | адрес HTTP-сервера |
| `LOG_LEVEL` | `info` | уровень логов: `debug`, `info`, `warn`, `error` |
| `SHUTDOWN_TIMEOUT` | `10s` | общий бюджет остановки: дождаться текущих запросов, дообработать очередь опроса, дописать телеметрию и закрыть пул |
| `HTTP_READ_HEADER_TIMEOUT` | `5s` | время на чтение заголовков запроса |
| `HTTP_READ_TIMEOUT` | `10s` | время на чтение всего запроса |
| `HTTP_WRITE_TIMEOUT` | `15s` | время на обработку и запись ответа |
| `HTTP_IDLE_TIMEOUT` | `60s` | сколько держать простаивающее keep-alive соединение |
| `HTTP_PING_TIMEOUT` | `1s` | таймаут проверки БД в `/ready` |
| `DATABASE_URL` | — | **обязательная**, строка подключения к PostgreSQL |
| `DATABASE_MAX_CONNS` | `10` | максимум соединений в пуле |
| `DATABASE_MIN_CONNS` | `2` | сколько соединений держать открытыми без нагрузки |
| `DATABASE_MAX_CONN_LIFETIME` | `30m` | время жизни соединения |
| `DATABASE_CONNECT_TIMEOUT` | `5s` | таймаут подключения к БД (и `Ping` на старте) |
| `DATABASE_QUERY_TIMEOUT` | `3s` | таймаут одного запроса к БД |
| `OTEL_SERVICE_NAME` | `trip-service` | `service.name` в трейсах и метриках, `service` в логах |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4318` | адрес коллектора |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf` | `grpc` или `http/protobuf` |
| `OTEL_TRACES_SAMPLER` | `parentbased_always_on` | сэмплер трейсов по спецификации OTel |
| `OTEL_TRACES_SAMPLER_ARG` | `1` | доля трейсов для `*traceidratio` |
| `OTEL_RESOURCE_ATTRIBUTES` | — | дополнительные атрибуты ресурса, переопределяют значения по умолчанию |
| `OTEL_METRIC_EXPORT_INTERVAL` | `60000` | интервал отправки метрик, мс (читает SDK) |
| `POSITION_*`, `PUSH_*` | | опрос устаревших поездок, см. [Параметры](#параметры) |

Если переменная задана с неверным значением (например `DATABASE_MAX_CONNS=abc`
или `OTEL_EXPORTER_OTLP_PROTOCOL=json`) или не задан `DATABASE_URL` или `PUSH_HTTP_URL`, сервис не
стартует и пишет, что не так. Если БД недоступна на старте, сервис тоже не
стартует. Недоступный коллектор старт не блокирует.

## API

Контракт: `contracts/openapi/trip-service.openapi.yaml`.

| Метод | Путь | Ответы |
|---|---|---|
| `POST` | `/api/v1/trips` | `201`, `200` (повтор с `Idempotency-Key`), `400`, `409`, `500` |
| `GET` | `/api/v1/trips/{tripId}` | `200`, `400`, `404`, `500` |
| `POST` | `/api/v1/trips/{tripId}/finish` | `200`, `400`, `404`, `409`, `500` |
| `POST` | `/api/v1/trips/{tripId}/positions` | `201`, `400`, `404`, `409`, `500` |
| `GET` | `/api/v1/trips/{tripId}/positions` | `200`, `400`, `404`, `500` |
| `GET` | `/health` | `200` |
| `GET` | `/ready` | `200`, `503` |

Ошибки отдаются в `application/problem+json` (RFC 9457) с полем `code`:
`invalid_request`, `trip_not_found`, `trip_completed`, `driver_busy`,
`idempotency_conflict`, `internal_error`.

Координату принимает только активная поездка (`409` для завершённой);
`recorded_at` может опережать часы сервера не больше чем на минуту. Маршрут
отдаётся целиком, по `recorded_at`, затем по `id`; у поездки без точек —
`{"positions": []}`.

`/health` отвечает `200`, пока жив процесс, и в БД не ходит. `/ready` делает
`Ping` PostgreSQL и отвечает `503`, если БД недоступна.

## Структура

```
cmd/trip-service/            main: конфиг, container.New, запуск, graceful shutdown
internal/config/             чтение и проверка переменных окружения
internal/container/          создаёт все зависимости и связывает их
internal/domain/trip/        поездка, точка маршрута, правила, доменные ошибки
internal/usecase/trip/       create, get, finish, addposition, listpositions
internal/http/trip/          хендлеры тех же сценариев, tripapi — маппинг в ответ
internal/http/domainerror/   ошибка → Problem, одно место
internal/http/middleware/    Recover, Tracing, Logging, Metrics
internal/http/router/        адаптер к ServerInterface из oapi-codegen
internal/repository/trip/    SQL поездок и ключей идемпотентности, интеграционные тесты
internal/infra/postgres/     пул pgx, трейсер запросов; transaction/ — менеджер транзакций
internal/infra/telemetry/    OpenTelemetry SDK, slog, бизнес-счётчики, метрики опроса
internal/worker/positions/   сканер, очередь, пул воркеров, запуск и остановка
internal/gateway/push/       HTTP-клиент Push Service
internal/generated/          код из OpenAPI (не править руками, make generate)
migrations/                  миграции goose
contracts/                   копия контрактов курса
deploy/                      Dockerfile
```

## Решения

### Уровень изоляции

Транзакции открываются с `READ COMMITTED` (задаётся явно в `transaction.Manager.Do`).
От гонок в сервисе защищает не уровень изоляции, а уникальный индекс и
блокировка строки (см. ниже) — оба работают на `READ COMMITTED`. Более
строгие уровни (`REPEATABLE READ`, `SERIALIZABLE`) ничего бы здесь не добавили,
но принесли бы ошибки сериализации, которые пришлось бы обрабатывать повтором.

### Менеджер транзакций

`infra/postgres/transaction.Manager` с методом `Do(ctx, fn)`:

- `Do` открывает транзакцию (`BeginTx`), кладёт её в `context` под
  неэкспортируемым ключом `txKey{}` и вызывает `fn` с этим контекстом;
- `fn` вернула `nil` — `COMMIT`; вернула ошибку — `ROLLBACK`, ошибка
  возвращается наружу без изменений (чтобы наверху работал `errors.Is`);
- откат сделан через `defer`, поэтому он выполняется и при панике внутри `fn`.
  После успешного `COMMIT` этот `Rollback` возвращает `pgx.ErrTxClosed`, и
  ошибка намеренно игнорируется;
- если в контексте уже есть транзакция, вложенный `Do` не открывает новую,
  а просто вызывает `fn` в текущей. Коммитит тот, кто открыл.

Репозиторий транзакцию аргументом не получает. Каждый метод берёт исполнителя
через `Manager.Executor(ctx)`: если в контексте есть транзакция — запрос идёт
через неё, если нет — через пул. Поэтому вызов репозитория вне `Do` просто
выполняется отдельным запросом через пул (так работает `GET /trips/{id}`).

Usecase знает только интерфейс `Do(ctx, fn) error` и ничего не знает про `pgx`.

Создание поездки — один `Do`: `INSERT` в `trips` и `INSERT` в
`trip_status_history`. Если вторая вставка падает, поездка тоже откатывается
(проверено интеграционным тестом).

### Запрет двух активных поездок у водителя

Частичный уникальный индекс в миграции `create_trips`:

```sql
CREATE UNIQUE INDEX trips_driver_active_uniq
    ON trips (driver_id)
    WHERE status = 'active';
```

В индекс попадают только активные поездки, поэтому завершённых у водителя может
быть сколько угодно, а активная — одна. Проверку делает сама БД в момент
`INSERT`, окна между «проверили» и «вставили» нет. При двух одновременных
запросах второй ждёт первый на индексе и получает ошибку `23505`. Репозиторий
распознаёт её по коду и имени ограничения и возвращает `trip.ErrDriverBusy`,
ручка отвечает `409 driver_busy`.

Проверка `SELECT` перед `INSERT` не подошла бы: два параллельных запроса оба
увидели бы «активных нет» и оба вставили бы поездку.

### Конкурентное завершение поездки

Usecase `finish` внутри `Do` читает поездку через `SELECT ... FOR UPDATE`,
вызывает доменный `trip.Finish(now)` и делает `UPDATE`. `FOR UPDATE` блокирует
строку до конца транзакции: второй параллельный `finish` ждёт, после `COMMIT`
первого получает уже `completed`, и `Finish` возвращает `ErrTripCompleted` →
`409 trip_completed`. `finished_at` не перезаписывается.

`Finish` разрешает переход только из `active`: любой другой статус, в том числе
будущий, по умолчанию запрещён.

### Идемпотентность создания поездки

`POST /api/v1/trips` с заголовком `Idempotency-Key`:

| Запрос | Ответ |
|---|---|
| первый с этим ключом | `201`, поездка создана |
| тот же ключ и те же данные | `200` и та же поездка, вторая не создаётся |
| тот же ключ, другие данные | `409 idempotency_conflict` |
| без заголовка | как обычно |

Ключи хранятся в таблице `idempotency_keys`: ключ, данные запроса одной строкой
и `id` созданной поездки. Повтор от конфликта отличается сравнением этих данных.
Повтор не считается новой поездкой: ни лога `trip created`, ни счётчика.

**Ключ живёт 24 часа** (константа в `usecase/trip/create`). Этого хватает на
повторы после сбоя сети. Просроченный ключ удаляется при следующем запросе с
ним и считается новым.

**Одновременные запросы с одним ключом.** Ключ занимается в той же транзакции,
что и создание поездки, и **до** неё: `INSERT ... ON CONFLICT (key) DO NOTHING`.
Второй запрос ждёт первый на первичном ключе. Первый закоммитил — второй видит
занятый ключ и отдаёт ту же поездку (`200`) или `409`. Первый откатился (например,
`driver_busy`) — ключ откатился вместе с ним, второй создаёт поездку сам.

### Координаты не по порядку

Телефон копит точки без сети и присылает пачкой, поэтому старая точка может
прийти после свежей. `last_position_at` сдвигается только вперёд, сравнение — в
самом `UPDATE`:

```sql
UPDATE trips SET last_position_at = $2, updated_at = $2
WHERE id = $1 AND (last_position_at IS NULL OR last_position_at < $2)
```

Чтение значения в Go и запись следом дали бы гонку check-then-act. `IS NULL`
нужен для первой точки: `NULL < $2` — это не `true`, и без него первая точка
не записалась бы. Строка поездки перед этим берётся `FOR UPDATE`: иначе
параллельное завершение проскочило бы между проверкой статуса и `INSERT`.

### Индекс под выборку для опроса

```sql
CREATE INDEX CONCURRENTLY trips_active_stale_idx
    ON trips ((COALESCE(last_position_at, started_at)), id)
    WHERE status = 'active';
```

Тот же индекс обслуживает продолжение порций: условие
`(COALESCE(...), id) > ($время, $id)` попадает в `Index Cond`, и Postgres
начинает чтение индекса прямо с этой точки.

Частичный — в нём только активные поездки, завершённые его не раздувают. По
выражению — запрос фильтрует и сортирует по `COALESCE`, и выражение в запросе
совпадает с индексом буква в букву (константа `lastSeenExpr`). `id` вторым ключом
даёт стабильный порядок. Статус в запросе записан литералом, а не параметром:
с `status = $1` план, закешированный без значений параметров, не может доказать
условие частичного индекса и уходит в seq scan. `CONCURRENTLY` не блокирует запись
в живую таблицу, поэтому миграция отдельная и с `-- +goose NO TRANSACTION`.

### Линтер

`.golangci.yml` — конфиг курса без изменений в наборе линтеров, плюс правила
`depguard` для `internal/http` (третья строка таблицы п. 4.2) и запрет
`internal/generated` в usecase. `nolint` стоят точечно с причиной: `int32(status)` в
`domainerror` (статус из констант `net/http`) и приведение
`POSITION_SCAN_BATCH_SIZE` к `uint64` в container (значение > 0 проверено при
чтении конфига).

## Проверка

```bash
# создание
curl -sS -X POST localhost:8080/api/v1/trips \
  -H 'content-type: application/json' \
  -d '{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
       "driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5",
       "start_point":{"latitude":59.9398,"longitude":30.3146},
       "end_point":{"latitude":59.9290,"longitude":30.3626},
       "price":1450}'

# получение и завершение
curl -sS localhost:8080/api/v1/trips/$TRIP_ID
curl -sS -X POST localhost:8080/api/v1/trips/$TRIP_ID/finish -i

# 20 одновременных созданий на одного водителя: ожидается один 201
seq 20 | xargs -P20 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST localhost:8080/api/v1/trips -H 'content-type: application/json' \
  -d @trip.json | sort | uniq -c
```

### Ручная проверка опроса

```bash
# создать поездку и не слать координаты: через POSITION_STALE_AFTER в логах
# Push Service появляется REQUEST_POSITION, не чаще раза за POSITION_CHECK_INTERVAL
tripgoctl environment logs push-service

# слать координаты каждые 5 секунд — команд быть не должно
while true; do
  curl -sS -X POST localhost:8080/api/v1/trips/$TRIP_ID/positions \
    -H 'content-type: application/json' \
    -d "{\"coordinates\":{\"latitude\":59.93,\"longitude\":30.33},\"recorded_at\":\"$(date -u +%FT%TZ)\"}" > /dev/null
  sleep 5
done
```

## Материалы курса

[Курс и задания](https://github.com/course-go-autumn-2026/course) · [Локальное окружение](https://github.com/course-go-autumn-2026/course-infra) · [Правила сдачи](https://github.com/course-go-autumn-2026/course/blob/main/homework/docs/grading.md)
