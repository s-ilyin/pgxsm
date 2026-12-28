package pgxsm

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// errNilBatch возвращается при попытке отправить nil-батч.
var errNilBatch = errors.New("batch is nil")

// Shard — API для работы с конкретным шардом.
// Реализует pgx-подобные методы Exec/Query/QueryRow/SendBatch/Begin/BeginTx,
// поэтому репозитории могут зависеть от собственного узкого интерфейса
// и не импортировать pgxsm.Client.
type Shard struct {
	client *Client
	id     ShardID
	name   string
	pool   Pool
	role   ClusterRole
}

// resolveIDForRole создаёт API шарда для указанного ID и роли.
func (c *Client) resolveIDForRole(id ShardID, role ClusterRole) (*Shard, error) {
	spec, pool, err := c.shardTargetForRole(id, role)
	if err != nil {
		return nil, err
	}
	return &Shard{
		client: c,
		id:     id,
		name:   spec.Name,
		pool:   pool,
		role:   role,
	}, nil
}

// ResolveID возвращает API шарда с указанным ID на роли этого клиента.
// Для корневого *Client это RoleMaster; для представления из WithRole — его роль.
func (c *Client) ResolveID(id ShardID) (*Shard, error) {
	return c.resolveIDForRole(id, c.role)
}

// ResolveKey возвращает API шарда, вычисленного по ключу, на роли этого клиента.
func (c *Client) ResolveKey(key Prehasher) (*Shard, error) {
	return c.resolveKeyForRole(key, c.role)
}

// ID возвращает идентификатор шарда.
func (s *Shard) ID() ShardID {
	return s.id
}

// Name возвращает логическое имя шарда.
func (s *Shard) Name() string {
	return s.name
}

// Role возвращает роль кластера, к пулу которой привязан шард.
// Для корневого *Client это RoleMaster; для представлений из WithRole — выбранная роль.
func (s *Shard) Role() ClusterRole {
	return s.role
}

// operationInfo собирает метаданные операции шарда для Observer.
func (s *Shard) operationInfo(op Operation) OperationInfo {
	return OperationInfo{
		Operation: op,
		ShardID:   s.id,
		ShardName: s.name,
		Role:      s.role,
	}
}

// startOperation запускает наблюдение операции шарда через Observer клиента.
func (s *Shard) startOperation(ctx context.Context, op Operation) (context.Context, func(error)) {
	return s.client.startOperation(ctx, s.operationInfo(op))
}

// Exec выполняет запрос в шарде.
func (s *Shard) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	lease, err := s.client.acquireLease()
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	defer lease.Release()

	if !s.client.hasObserver() {
		return s.pool.Exec(ctx, sql, args...)
	}

	ctx, finish := s.startOperation(ctx, OpExec)
	tag, err := s.pool.Exec(ctx, sql, args...)
	finish(err)
	return tag, err
}

// Query выполняет запрос в шарде.
//
// Lease удерживается не до возврата метода, а до Close/исчерпания строк:
// возвращённый pgx.Rows оборачивается в leasedRows, чтобы Shutdown ждал
// фактического освобождения соединения.
func (s *Shard) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	lease, err := s.client.acquireLease()
	if err != nil {
		return nil, err
	}
	// Если строки не были переданы владельцу (ошибка, nil или паника),
	// lease освобождается автоматически.
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	if !s.client.hasObserver() {
		rows, err := s.pool.Query(ctx, sql, args...)
		if err != nil || rows == nil {
			return rows, err
		}
		handedOff = true
		return &leasedRows{Rows: rows, lease: lease}, nil
	}

	ctx, finish := s.startOperation(ctx, OpQuery)
	rows, err := s.pool.Query(ctx, sql, args...)
	finish(err)
	if err != nil || rows == nil {
		return rows, err
	}
	handedOff = true
	return &leasedRows{Rows: rows, lease: lease}, nil
}

// QueryRow выполняет запрос одной строки в шарде.
// Lease удерживается до Scan результата, а при включённом Observer операция
// также завершается при вызове Scan. Если клиент закрывается, возвращается
// pgx.Row, который вернёт ErrClientClosed при Scan.
func (s *Shard) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	lease, err := s.client.acquireLease()
	if err != nil {
		return &errorRow{err: err}
	}
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	ctx, finish := s.client.startOperation(ctx, s.operationInfo(OpQueryRow))
	row := s.pool.QueryRow(ctx, sql, args...)
	if row == nil {
		finish(nil)
		return nil
	}
	handedOff = true
	return &leasedRow{row: row, finish: finish, lease: lease}
}

// SendBatch отправляет батч в шард. Входной батч не модифицируется.
// Lease удерживается до Close у результата; при включённом Observer операция
// также завершается при вызове Close. При закрытом клиенте возвращается
// результат, который вернёт ErrClientClosed. Для nil-батча возвращается
// результат с ошибкой "batch is nil".
func (s *Shard) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	lease, err := s.client.acquireLease()
	if err != nil {
		return &batchResultsWithError{err: err}
	}
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	if batch == nil {
		if s.client.hasObserver() {
			_, finish := s.startOperation(ctx, OpSendBatch)
			finish(errNilBatch)
		}
		return &batchResultsWithError{err: errNilBatch}
	}

	clone := cloneBatch(batch)
	if !s.client.hasObserver() {
		// Без Observer оборачиваем результат только ради lifecycle:
		// finish — noop, lease освободится на Close.
		br := s.pool.SendBatch(ctx, clone)
		handedOff = true
		return observeBatchResults(br, noopFinish, lease)
	}

	ctx, finish := s.startOperation(ctx, OpSendBatch)
	br := s.pool.SendBatch(ctx, clone)
	handedOff = true
	return observeBatchResults(br, finish, lease)
}

// Begin начинает транзакцию в шарде.
//
// Lease, полученный здесь, передаётся в wrapTx и удерживается до Commit или
// Rollback: так Shutdown ждёт завершения всей транзакции, а не только BEGIN.
func (s *Shard) Begin(ctx context.Context) (pgx.Tx, error) {
	lease, err := s.client.acquireLease()
	if err != nil {
		return nil, err
	}
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	ctx, finish := s.startOperation(ctx, OpBegin)
	tx, err := s.pool.Begin(ctx)
	finish(err)
	if err != nil {
		return nil, err
	}
	handedOff = true
	return s.wrapTx(tx, lease), nil
}

// BeginTx начинает транзакцию с опциями в шарде.
// Lease удерживается до Commit или Rollback аналогично Begin.
func (s *Shard) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	lease, err := s.client.acquireLease()
	if err != nil {
		return nil, err
	}
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	ctx, finish := s.startOperation(ctx, OpBeginTx)
	tx, err := s.pool.BeginTx(ctx, txOptions)
	finish(err)
	if err != nil {
		return nil, err
	}
	handedOff = true
	return s.wrapTx(tx, lease), nil
}

// wrapTx оборачивает транзакцию шарда в wrapTx с его ролью и lease.
func (s *Shard) wrapTx(tx pgx.Tx, lease *clientLease) pgx.Tx {
	return &wrapTx{
		tx:        tx,
		client:    s.client,
		shardID:   s.id,
		shardName: s.name,
		role:      s.role,
		lease:     lease,
	}
}

// cloneBatch создаёт копию батча, чтобы исходный батч можно было безопасно
// переиспользовать и отправлять в разные шарды.
func cloneBatch(batch *pgx.Batch) *pgx.Batch {
	clone := &pgx.Batch{
		QueuedQueries: make([]*pgx.QueuedQuery, len(batch.QueuedQueries)),
	}
	for i, q := range batch.QueuedQueries {
		if q == nil {
			continue
		}
		cp := *q
		clone.QueuedQueries[i] = &cp
	}
	return clone
}
