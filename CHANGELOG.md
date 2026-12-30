# Changelog

Все заметные изменения `pgxsm` фиксируются в этом файле.

Формат основан на [Keep a Changelog](https://keepachangelog.com/ru/1.1.0/),
проект следует [Semantic Versioning](https://semver.org/lang/ru/).

## [Unreleased]

### Added

- Shard-first ядро `pgxsm`: конфигурация `Config{Shards []ShardSpec}`, загрузка YAML
  со строгим разбором, явный `ShardID` и immutable-имена шардов.
- Rendezvous hashing (`rendezvous-xxhash-v1`) с маршрутизацией по `ShardSpec.Name`;
  результат не зависит от порядка шардов в конфигурации. Предусмотрены `Router`,
  `ResolveID`, `ResolveKey` и handle `Shard`.
- Типобезопасный API `Query[T, R]`, `Exec[T]`, `ForEachRow[R]`, батчевые операции
  через `BatchRunner`/`Sharder`, ограничение параллелизма `WithConcurrency` и
  выполнение батчей в транзакции `WithBatchTx`.
- Транзакции `Shard.Begin*`, `Client.BeginShard*`, `Client.BeginPrehasher*`,
  включая callback-варианты `BeginFunc`/`BeginTxFunc`.
- Роли кластера `master`, `sync`, `async` с отдельными DSN, `WithRole`,
  `PingRole` и `StatsForRole`.
- Структурированные ошибки `ShardError`, `MultiShardError`, `BatchResults.Err()`
  и классификация `ClassifyError`, `IsRetryable`, `SQLState`.
- Наблюдаемость: `Observer`/`ObserverFunc`, `WithPoolTracer`, `Ping`, `Stats`,
  а также отдельные модули-адаптеры `contrib/prometheus` и `contrib/otel`.
- Жизненный цикл клиента `open → draining → closed`, идемпотентный
  `Shutdown(ctx)` с ожиданием in-flight операций.
- Юнит-тесты, интеграционные тесты на двух шардах под тегом `pgxsm_integration`,
  проверка покрытия и CI с матрицей PostgreSQL 15–18.
- Документация: README, CHANGELOG, SECURITY, CONTRIBUTING и GitHub-шаблоны.
