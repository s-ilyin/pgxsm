# pgxsm

Легковесная библиотека шардирования PostgreSQL поверх [`pgx`](https://github.com/jackc/pgx).

`pgxsm` — shard-first версия [`pgxs`](https://github.com/s-ilyin/pgxs): только шарды, без бакетов и схем. Маршрутизация выполняется по алгоритму rendezvous hashing (HRW) с `xxhash`, логические имена шардов неизменяемы и участвуют в хеше, а физические адреса кластеров задаются только в DSN.

> **Важно:** формат `pgxsm` несовместим с `pgxs` по конфигурации и маршрутизации. Переноса данных между `pgxs` и `pgxsm` нет — это отдельная задача.

---

## Возможности

- **Только шарды.** Нет `BucketID`, `Mapping`, `SchemaPrefix` и подстановки `{schema}`: SQL выполняется как есть, схема задаётся DSN/`search_path`/`public`.
- **Rendezvous hashing.** Владелец ключа определяется по `hash(prehash || shard.Name)`; результат не зависит от порядка шардов в конфиге. Алгоритм зафиксирован константой `RendezvousHashVersion = "rendezvous-xxhash-v1"`.
- **Явный `ShardID`.** Числовой ID задаётся в конфиге (`id`) и не зависит от позиции шарда.
- **YAML-конфигурация.** Строгий разбор: неизвестные поля приводят к ошибке.
- **Дженерики.** `Query[T, R]`, `Exec[T]`, `ForEachRow[R]` — типобезопасный API без рефлексии.
- **Пакетные операции.** Запросы группируются по шардам и отправляются одним `pgx.Batch`; шарды обрабатываются параллельно через `errgroup` с ограничением `WithConcurrency`.
- **Транзакции.** `Shard.Begin`/`BeginTx`/`BeginFunc`/`BeginTxFunc` и `Client.BeginShard*`/`BeginPrehasher*`; батчи можно выполнять в транзакции (`WithBatchTx`).
- **Роли кластера.** `master`, `sync`, `async` через `WithRole` и отдельные DSN в `ShardSpec`.
- **Структурированные ошибки.** `ShardError`, `MultiShardError` с `Shards()`/`ShardsByName()`, `BatchResults.Err()`, а также `ErrorKind`, `ClassifyError`, `IsRetryable`, `SQLState`.
- **Наблюдаемость.** `Observer` / `ObserverFunc` для операций клиента, шарда и транзакций; `WithPoolTracer` для SQL-трассировки pgx; `Ping`/`PingRole` и `Stats`/`StatsForRole`. Готовые адаптеры Prometheus и OpenTelemetry — в отдельных модулях `contrib/prometheus` и `contrib/otel`.
- **Жизненный цикл.** Состояния `open → draining → closed`, идемпотентный `Shutdown(ctx)` с ожиданием in-flight операций, `State()` и `InFlight()`.
- **Без внутренних retry.** Повторные попытки — ответственность вызывающей стороны (см. [Retry-хелпер](#retry-хелпер)).
- **Без кросс-шардовых операций.** Транзакции и запросы выполняются только в рамках одного шарда.

---

## Как работает маршрутизация

```
key ──► Prehasher.Prehash() ──► rendezvous(ShardSpec.Name) ──► ShardID ──► пул роли ──► SQL
```

1. Ключ реализует `Prehasher` и возвращает `prehash []byte`.
2. Для каждого шарда вычисляется вес `xxhash(length-prefixed prehash || length-prefixed Name)`.
3. Побеждает шард с максимальным весом; при равенстве — лексикографически меньшее имя.
4. Все записи одного шарда попадают в один `pgx.Batch`.

Логическое имя шарда — часть хеша. **Переименование шарда меняет владельца ключей** и требует переноса данных. Физическое имя кластера/хоста в DSN на маршрутизацию не влияет.

---

## Установка

```bash
go get github.com/s-ilyin/pgxsm
```

Требуется Go 1.25+ и `pgx/v5`.

Адаптеры метрик подключаются отдельными модулями:

```bash
go get github.com/s-ilyin/pgxsm/contrib/prometheus
go get github.com/s-ilyin/pgxsm/contrib/otel
```

---

## Быстрый старт

### 1. Конфигурация

```go
cfg := pgxsm.Config{
    Shards: []pgxsm.ShardSpec{
        {
            ID:        0,
            Name:      "shard-1",
            MasterDSN: "postgres://user:pass@host1:5432/db",
            SyncDSN:   "postgres://user:pass@host1:5433/db",  // опционально
            AsyncDSN:  "postgres://user:pass@host1:5434/db",  // опционально
        },
        {
            ID:        1,
            Name:      "shard-2",
            MasterDSN: "postgres://user:pass@host2:5432/db",
        },
    },
}
```

YAML-вариант:

```yaml
shards:
  - id: 0
    name: shard-1
    master_dsn: postgres://user:pass@host1:5432/db
    sync_dsn: postgres://user:pass@host1:5433/db
    async_dsn: postgres://user:pass@host1:5434/db
  - id: 1
    name: shard-2
    master_dsn: postgres://user:pass@host2:5432/db
```

Загрузка конфига:

```go
cfg, err := pgxsm.LoadConfigFile("pgxsm.yaml")
// или
cfg, err := pgxsm.LoadConfig(reader)
```

`LoadConfig` использует строгий разбор: неизвестные поля возвращают ошибку. `Config.Validate()` проверяет непустоту и уникальность ID/имён, допустимые символы имени (`A-Za-z0-9._-`) и наличие `master_dsn`.

### 2. Создание клиента

```go
client, err := pgxsm.New(ctx, cfg,
    pgxsm.WithConcurrency(4),
    pgxsm.WithBatchTx(true),
)
if err != nil {
    log.Fatal(err)
}
defer func() {
    shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    if err := client.Shutdown(shutdownCtx); err != nil {
        log.Printf("pgxsm shutdown: %v", err)
    }
}()
```

### 3. Модель

```go
type UserID string

func (u UserID) Prehash() []byte { return []byte(u) }

type User struct {
    ID   UserID
    Name string
    Age  int
}
```

### 4. Массовая вставка

Callback запроса не получает `ShardID`: маршрутизация уже выполнена по `prehasher`.

```go
users := []User{
    {ID: "user_1", Name: "Alice", Age: 30},
    {ID: "user_2", Name: "Bob", Age: 25},
}

results, err := pgxsm.Exec(ctx, client, users,
    func(u User) []byte { return u.ID.Prehash() },
    func(u User) (string, []any) {
        return `INSERT INTO users (id, name, age) VALUES ($1, $2, $3)`,
            []any{u.ID, u.Name, u.Age}
    },
)
```

### 5. Одиночные операции

```go
shard, err := client.ResolveKey(userID) // или client.ResolveID(pgxsm.ShardID(1))
if err != nil {
    return err
}

tag, err := shard.Exec(ctx,
    `INSERT INTO users (id, name) VALUES ($1, $2)`,
    userID, "Alice")

rows, err := shard.Query(ctx,
    `SELECT id FROM users WHERE id = $1`, userID)

row := shard.QueryRow(ctx,
    `SELECT name FROM users WHERE id = $1`, userID)
```

Одной строкой без явного `Shard`:

```go
client.ExecShard(ctx, 1, sql, args...)
client.QueryShard(ctx, 1, sql, args...)
client.QueryRowShard(ctx, 1, sql, args...)
client.SendBatchShard(ctx, 1, batch)

client.ExecPrehasher(ctx, key, sql, args...)
client.QueryPrehasher(ctx, key, sql, args...)
client.QueryRowPrehasher(ctx, key, sql, args...)
```

### 6. Запрос ко всем шардам

```go
ids, err := pgxsm.ForEachRow(ctx, client,
    func(rows pgx.Rows) (string, error) {
        var id string
        err := rows.Scan(&id)
        return id, err
    },
    `SELECT id FROM users WHERE age > $1`,
    18,
)
```

`ForEachRow` выполняет SQL один раз на каждый шард.

---

## Работа из репозиториев микросервиса

### Одиночные операции и транзакции: `Shard`

`*pgxsm.Shard` — handle конкретного шарда. Он реализует pgx-подобные методы, поэтому репозиторий может объявить узкий интерфейс и не зависеть от `*pgxsm.Client`:

```go
package usersrepo

type DB interface {
    Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
    Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
    QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type UserRepo struct {
    db DB
}

func NewUserRepo(db DB) *UserRepo {
    return &UserRepo{db: db}
}
```

В composition root:

```go
shard, err := client.ResolveKey(userID)
if err != nil {
    return err
}
repo := usersrepo.NewUserRepo(shard)
user, err := repo.Get(ctx, userID)
```

Транзакция:

```go
shard, err := client.ResolveKey(userID)
if err != nil {
    return err
}
tx, err := shard.Begin(ctx) // tx реализует pgx.Tx
if err != nil {
    return err
}
defer tx.Rollback(ctx)

repo := usersrepo.NewUserRepo(tx)
if _, err := repo.Create(ctx, user); err != nil {
    return err
}
return tx.Commit(ctx)
```

Или callback-вариант — библиотека сама сделает `Commit` при успехе и `Rollback` при ошибке или панике:

```go
return shard.BeginTxFunc(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
    repo := usersrepo.NewUserRepo(tx)
    _, err := repo.Create(ctx, user)
    return err
})
```

`*pgxsm.Shard` и `*pgxsm.Client` предоставляют `BeginFunc`/`BeginTxFunc` и `BeginShardFunc`/`BeginTxShardFunc`/`BeginPrehasherFunc`/`BeginTxPrehasherFunc` соответственно.

### Массовые операции: интерфейс `BatchRunner`

Массовые функции принимают `pgxsm.BatchRunner`:

```go
type Sharder interface {
    Shards() []ShardID
    ShardForKey(prehash []byte) (ShardID, error)
}

type BatchRunner interface {
    Sharder
    Concurrency() int
    RunBatch(
        ctx context.Context,
        shard ShardID,
        build func(*pgx.Batch),
        consume func(br pgx.BatchResults, batchLen int) error,
    ) error
}
```

`*pgxsm.Client` (и role-bound представления из `WithRole`) реализует `BatchRunner`. В unit-тестах сервиса достаточно фейка, реализующего `BatchRunner`, без реального клиента и БД.

---

## Конфигурация

### `ShardSpec`

| Поле Go | YAML | Описание |
|---|---|---|
| `ID` | `id` | Явный числовой `ShardID` (`uint`). Уникален в конфиге. |
| `Name` | `name` | Логическое неизменяемое имя для rendezvous-хеша. Уникально; `A-Za-z0-9._-`. |
| `MasterDSN` | `master_dsn` | DSN мастера, обязателен. |
| `SyncDSN` | `sync_dsn` | DSN синхронной реплики, опционально. |
| `AsyncDSN` | `async_dsn` | DSN асинхронной реплики, опционально. |

Если DSN роли не задан, роль считается недоступной для этого шарда; fallback на мастер отсутствует.

`New` принимает `Config` по значению и глубоко копирует срез `Shards`.

### Опции клиента

| Опция | Описание |
|---|---|
| `WithConcurrency(n)` | Максимум одновременно обрабатываемых шардов. По умолчанию — `DefaultConcurrency(shards)`. |
| `WithBatchTx(enabled)` | Оборачивать каждый батч `RunBatch` в транзакцию. По умолчанию `true`. |
| `WithPoolOptions(opts...)` | Настройки пулов `pgxpool`. |
| `WithObserver(observer)` | Хук наблюдаемости операций `pgxsm`. |

### Опции пула

| Опция | Описание |
|---|---|
| `WithPoolMaxConns(n)` | Максимум соединений в пуле. |
| `WithPoolMinConns(n)` | Минимум соединений. |
| `WithPoolMaxConnIdleTime(d)` | Время жизни неактивного соединения. |
| `WithPoolHealthCheckPeriod(d)` | Интервал проверки здоровья. |
| `WithPoolMaxConnLifetime(d)` | Максимальное время жизни соединения. |
| `WithPoolConnConfig(fn)` | Произвольная настройка `*pgxpool.Config`. |
| `WithPoolTracer(tracer)` | Устанавливает `pgx.QueryTracer` на соединения пула. |

---

## API

### Массовые операции

```go
func Query[T any, R any](
    ctx context.Context,
    db BatchRunner,
    src []T,
    prehasher func(T) []byte,
    query func(T) (sql string, args []any),
    scanRows func(pgx.Rows) (R, error),
) ([]R, error)

func Exec[T any](
    ctx context.Context,
    db BatchRunner,
    rows []T,
    prehasher func(T) []byte,
    query func(T) (sql string, args []any),
) (*ExecResult, error)

func ForEachRow[R any](
    ctx context.Context,
    db BatchRunner,
    scanRows func(pgx.Rows) (R, error),
    sql string,
    args ...any,
) ([]R, error)
```

`Exec` возвращает `*ExecResult` (`BatchResults` по `ShardID`, `RowsAffected`, `Total`) и `*MultiShardError` по всем упавшим шардам. Даже при ошибке результат содержит частичные данные успешных шардов и ошибки по неуспешным в `BatchResults`.

`Query` и `ForEachRow` при ошибке хотя бы одного шарда возвращают `nil` и `*MultiShardError`.

### Роутер

```go
router, err := pgxsm.NewRouter(cfg.Shards)
id, err := router.ShardForKey(prehash)
shards := router.Shards()      // []ShardID, отсортированы по ID
version := router.Version()    // pgxsm.RendezvousHashVersion
```

`Client` также реализует `Shards() []ShardID`, `ShardForKey(prehash []byte) (ShardID, error)` и `ShardName(id ShardID) (string, error)`.

### Handle шарда

```go
func (c *Client) ResolveID(id ShardID) (*Shard, error)
func (c *Client) ResolveKey(key Prehasher) (*Shard, error)

func (s *Shard) ID() ShardID
func (s *Shard) Name() string
func (s *Shard) Role() ClusterRole
func (s *Shard) Exec(ctx, sql, args...) (pgconn.CommandTag, error)
func (s *Shard) Query(ctx, sql, args...) (pgx.Rows, error)
func (s *Shard) QueryRow(ctx, sql, args...) pgx.Row
func (s *Shard) SendBatch(ctx, batch *pgx.Batch) pgx.BatchResults
func (s *Shard) Begin(ctx) (pgx.Tx, error)
func (s *Shard) BeginTx(ctx, opts pgx.TxOptions) (pgx.Tx, error)
func (s *Shard) BeginFunc(ctx, fn func(pgx.Tx) error) error
func (s *Shard) BeginTxFunc(ctx, opts pgx.TxOptions, fn func(pgx.Tx) error) error
```

`Shard.SendBatch` не изменяет переданный `*pgx.Batch`, поэтому батч можно переиспользовать для разных шардов.

### Роли кластера

```go
type ClusterRole int

const (
    RoleMaster ClusterRole = iota // master — по умолчанию
    RoleSync                      // sync
    RoleAsync                     // async
)
```

```go
syncClient, err := client.WithRole(pgxsm.RoleSync)
shard, err := syncClient.ResolveID(0) // пул роли sync
```

`WithRole` возвращает неизменяемое представление `*Client`, разделяющее пулы, Observer и lifecycle с исходным клиентом. Все его операции (`ResolveID`/`ResolveKey`, `ExecShard`/`Query*`, `Begin*`, `RunBatch`, `Ping`, `Stats`, массовые операции) используют выбранную роль. Автоматического fallback на мастер нет: если роль не настроена, возвращается `ErrRoleUnavailable`; неизвестная роль — `ErrInvalidRole`.

### Жизненный цикл

```go
client.State()        // StateOpen / StateDraining / StateClosed
client.InFlight()     // число активных операций
client.Shutdown(ctx)  // дождаться in-flight, закрыть пулы
```

`Shutdown` идемпотентен; после его начала новые операции возвращают `ErrClientClosed`, а уже начатые — дожидаются завершения (включая открытые `Rows`, незакрытые `BatchResults` и транзакции до `Commit`/`Rollback`). Если контекст истёк, возвращается ошибка контекста.

### Ошибки и классификация

```go
type ShardError struct {
    ShardID   ShardID
    ShardName string
    Role      ClusterRole
    Err       error
}

type MultiShardError struct {
    Errs []*ShardError
}
```

- `MultiShardError.Shards() map[ShardID]error` — ошибки по ID шарда.
- `MultiShardError.ShardsByName() map[string]error` — ошибки по логическому имени.
- `errors.Is`/`errors.As` работают по всем шардам и исходным ошибкам.
- `BatchResults.Err()` и `ExecResult.Err()` возвращают `*MultiShardError`.
- `ClassifyError(err)` возвращает консервативную категорию (`Permanent > Canceled > Ambiguous > Timeout > Unknown > Retryable`), `IsRetryable(err)` — `true` только для `ErrorKindRetryable`, `SQLState(err)` — SQLSTATE первой найденной ошибки PostgreSQL.

### Retry-хелпер

`pgxsm` не повторяет операции автоматически: библиотека только классифицирует ошибки
и отдаёт пошардовые ошибки, а политика retry остаётся за приложением. Минимальный
generic-хелпер для одной операции (с экспоненциальной задержкой и уважением к
`ctx`) выглядит так:

```go
func WithRetry[T any](
    ctx context.Context,
    attempts int,
    baseDelay time.Duration,
    op func(context.Context) (T, error),
) (T, error) {
    var zero T
    if attempts < 1 {
        return zero, errors.New("retry: attempts must be >= 1")
    }

    var lastErr error
    delay := baseDelay
    for attempt := 1; attempt <= attempts; attempt++ {
        value, err := op(ctx)
        if err == nil {
            return value, nil
        }
        lastErr = err

        if attempt == attempts || !pgxsm.IsRetryable(err) {
            return zero, lastErr
        }

        timer := time.NewTimer(delay)
        select {
        case <-ctx.Done():
            timer.Stop()
            return zero, errors.Join(lastErr, ctx.Err())
        case <-timer.C:
        }
        delay *= 2
    }

    return zero, lastErr
}
```

Пример для идемпотентного чтения в транзакции: при `serialization_failure`
(`40001`) и `deadlock_detected` (`40P01`) повторяется **вся транзакция**, а не
отдельный запрос:

```go
user, err := WithRetry(ctx, 5, 25*time.Millisecond, func(ctx context.Context) (User, error) {
    shard, err := client.ResolveKey(userID)
    if err != nil {
        return User{}, err
    }

    var id, name string
    err = shard.BeginTxFunc(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
        return tx.QueryRow(ctx,
            `SELECT id, name FROM users WHERE id = $1`, userID,
        ).Scan(&id, &name)
    })
    if err != nil {
        return User{}, err
    }
    return User{ID: UserID(id), Name: name}, nil
})
```

Для массовых операций учитывайте, что:

- `IsRetryable(multiErr)` для `*MultiShardError` возвращает `true` только если
  **все** упавшие шарды retryable; при смешанной ошибке он вернёт `false`;
- для частичного повтора разбирайте `multiErr.Shards()` (или
  `result.BatchResults` у `Exec`) и повторяйте только элементы, попавшие в
  шарды с `pgxsm.IsRetryable(shardErr)`;
- не повторяйте весь `Exec` целиком после частичного успеха: успешные шарды
  уже применили изменения, и повтор может создать дубликаты.

```go
func retryableItems[T any](
    client *pgxsm.Client,
    multi *pgxsm.MultiShardError,
    items []T,
    prehasher func(T) []byte,
) ([]T, error) {
    failed := multi.Shards()
    var retryItems []T
    for _, item := range items {
        shard, err := client.ShardForKey(prehasher(item))
        if err != nil {
            return nil, err
        }
        if shardErr, ok := failed[shard]; ok && pgxsm.IsRetryable(shardErr) {
            retryItems = append(retryItems, item)
        }
    }
    return retryItems, nil
}

result, err := pgxsm.Exec(ctx, client, items, prehasher, query)
if err == nil {
    return result, nil
}

var multi *pgxsm.MultiShardError
if errors.As(err, &multi) {
    retryItems, resolveErr := retryableItems(client, multi, items, prehasher)
    if resolveErr != nil {
        return result, resolveErr
    }
    // retryItems содержит только элементы шардов с retryable-ошибкой.
    // Успешные шарды уже применены и в повтор не попадают.
    // Передайте retryItems в следующий pgxsm.Exec и объедините результаты;
    // частичные результаты текущего запуска доступны в result.BatchResults.
    items = retryItems
}
```

Важные ограничения:

- `IsRetryable` возвращает `true` только для `ErrorKindRetryable`. Ошибки
  `ErrorKindAmbiguous` (например, `40003` или обрыв соединения без гарантии
  `SafeToRetry`) и `ErrorKindTimeout` по умолчанию не повторяются — повторяйте
  их только для идемпотентных операций и с новым бюджетом времени в контексте;
- для неидемпотентных изменений (`INSERT` без `ON CONFLICT` и т.п.) даже
  retryable-ошибка может означать, что запрос уже был применён; добавляйте
  идемпотентность или ключи идемпотентности на стороне приложения;
- задержку в реальном приложении лучше дополнять jitter, чтобы избежать
  синхронных повторов нескольких клиентов.

### Observer

```go
type OperationInfo struct {
    Operation Operation
    ShardID   ShardID
    ShardName string
    Role      ClusterRole
    BatchSize int // для OpBatch
}

type Observer interface {
    StartOperation(ctx context.Context, info OperationInfo) (context.Context, func(err error))
}
```

`OpExec`, `OpQuery`, `OpQueryRow`, `OpSendBatch`, `OpBegin`, `OpBeginTx`, `OpCommit`, `OpRollback`, `OpPrepare`, `OpCopyFrom`, `OpBatch`, `OpPing`. Для `QueryRow` и `SendBatch` завершение происходит при `Scan` и `Close` соответственно. Есть адаптер `ObserverFunc`.

### Ping и Stats

```go
err := client.Ping(ctx)                       // master по всем шардам
err = client.PingRole(ctx, pgxsm.RoleSync)    // указанная роль по всем шардам

stats := client.Stats()                       // map[ShardID]*pgxpool.Stat (роль клиента)
stats = client.StatsForRole(pgxsm.RoleSync)   // статистика конкретной роли
```

`Ping`/`PingRole` обходят все шарды, агрегируют ошибки в `*MultiShardError` и сообщают об операциях через Observer (`OpPing`).

### Интеграции: Prometheus и OpenTelemetry

Ядро `pgxsm` не зависит от Prometheus и OpenTelemetry. Есть отдельные адаптеры `contrib/prometheus` и `contrib/otel`, которые строятся поверх `Observer` и `StatsForRole`.

#### Prometheus

```go
import (
    "github.com/prometheus/client_golang/prometheus"
    pgxsmprom "github.com/s-ilyin/pgxsm/contrib/prometheus"
)

reg := prometheus.NewRegistry()
obs, err := pgxsmprom.NewObserver(reg,
    pgxsmprom.WithSQLStateLabel(true), // опционально: метка sqlstate
)
if err != nil {
    return err
}

client, err := pgxsm.New(ctx, cfg, pgxsm.WithObserver(obs))
if err != nil {
    return err
}
if err := pgxsmprom.RegisterPoolCollector(reg, client); err != nil {
    return err
}
```

Метрики операций:

- `pgxsm_operations_total{operation, shard_id, shard_name, role, outcome}`;
- `pgxsm_operation_errors_total{operation, shard_id, shard_name, role, error_kind[, sqlstate]}`;
- `pgxsm_operation_duration_seconds{operation, shard_id, shard_name, role}`;
- `pgxsm_operations_in_flight{operation, shard_id, shard_name, role}`;
- `pgxsm_batch_size{operation, shard_id, shard_name, role}` (для `OpBatch`).

Метрики пулов (`RegisterPoolCollector`):

- `pgxsm_pool_connections{shard_id, shard_name, role, state}` (`state`: `total`, `idle`, `acquired`, `constructing`, `max`);
- `pgxsm_pool_acquires_total`, `pgxsm_pool_acquire_duration_seconds_total`, `pgxsm_pool_empty_acquires_total`, `pgxsm_pool_canceled_acquires_total`, `pgxsm_pool_new_connections_total`, `pgxsm_pool_max_lifetime_destroyed_connections_total`, `pgxsm_pool_max_idle_destroyed_connections_total` — с метками `shard_id`, `shard_name`, `role`.

Настройки: `WithNamespace` меняет префикс имён (по умолчанию `pgxsm`), `WithDurationBuckets`/`WithBatchSizeBuckets` — корзины гистограмм, `WithSQLStateLabel` — метку `sqlstate`. В метках нет SQL-текста, аргументов и текста ошибок: только ограниченные значения `operation`, `shard_id`, `shard_name`, `role`, `outcome`/`error_kind` и опционально `sqlstate`. Для `QueryRow` и `SendBatch` длительность включает время до `Scan`/`Close`.

#### OpenTelemetry

```go
import (
    otelpgxsm "github.com/s-ilyin/pgxsm/contrib/otel"
    "go.opentelemetry.io/otel/trace"
)

obs, err := otelpgxsm.NewObserver(tracer, meter,
    otelpgxsm.WithSpanKind(trace.SpanKindClient), // значение по умолчанию
    otelpgxsm.WithSQLStateAttribute(true),        // опционально: атрибут sqlstate
)
if err != nil {
    return err
}

client, err := pgxsm.New(ctx, cfg, pgxsm.WithObserver(obs))
if err != nil {
    return err
}

reg, err := otelpgxsm.RegisterPoolMetrics(meter, client)
if err != nil {
    return err
}
defer reg.Unregister()
```

`NewObserver` создаёт span `pgxsm.<operation>` с атрибутами `db.system.name=postgresql`, `db.operation.name`, `pgxsm.shard.id`, `pgxsm.shard.name`, `pgxsm.role` и `pgxsm.batch.size` (для `OpBatch`), а при ошибке записывает `RecordError` и статус `Error` с kind ошибки. Если передать `nil` вместо `tracer`/`meter`, используются глобальные провайдеры OpenTelemetry.

Метрики операций: `pgxsm.operations`, `pgxsm.operation.errors`, `pgxsm.operation.duration` (гистограмма, unit `s`), `pgxsm.operations.in_flight` (up/down counter), `pgxsm.batch.size` (гистограмма, unit `{query}`).

`RegisterPoolMetrics` регистрирует observable-метрики: `pgxsm.pool.connections` (gauge, атрибут `state`), `pgxsm.pool.acquires`, `pgxsm.pool.acquire.duration` (unit `s`), `pgxsm.pool.empty_acquires`, `pgxsm.pool.canceled_acquires`, `pgxsm.pool.new_connections`, `pgxsm.pool.max_lifetime_destroyed_connections`, `pgxsm.pool.max_idle_destroyed_connections`. Возвращённый `metric.Registration` позволяет снять регистрацию (`Unregister`).

Атрибуты метрик: `db.system.name`, `db.operation.name`, `pgxsm.shard.id`, `pgxsm.shard.name`, `pgxsm.role`, а также `outcome`/`error_kind` и опционально `sqlstate`. Для пулов — `pgxsm.shard.id`, `pgxsm.shard.name`, `pgxsm.role`, для соединений дополнительно `state`.

---

## Различия с pgxs

| `pgxs` | `pgxsm` |
|---|---|
| Бакеты и `BucketID` | Только шарды и `ShardID` |
| `Config.Buckets`, `SchemaPrefix`, `Mapping` | `Config.Shards` со `ShardSpec` |
| `Shard{Name, DSN...}` | `ShardSpec{ID, Name, MasterDSN, SyncDSN, AsyncDSN}` |
| `Bucket` handle | `Shard` handle |
| `ResolveID(bucketID)`, `ResolveKey` | `ResolveID(shardID)`, `ResolveKey` |
| `ExecBucket`/`QueryBucket`/... | `ExecShard`/`QueryShard`/... |
| `BucketIdFromHash` + маппинг | Rendezvous hashing по `ShardID`/`Shard.Name` |
| `{schema}` и `ReplaceSchema` | Схемы не подставляются, SQL выполняется как есть |
| `BatchRunner.RunBatch(ctx, shardName, ...)` | `BatchRunner.RunBatch(ctx, shardID, ...)` |
| `ShardError{Shard string}` | `ShardError{ShardID, ShardName, Role}` |
| `OperationInfo.Bucket/Schema` | `OperationInfo.ShardID/ShardName/Role` |

Мигратор данных и кросс-шардовая логика в `pgxsm` не входят.
