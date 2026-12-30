package pgxsm

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// shardResolver — общий интерфейс для *Client и его role-bound представлений,
// позволяющий не дублировать обёртки одиночных операций.
type shardResolver interface {
	ResolveID(id ShardID) (*Shard, error)
	ResolveKey(key Prehasher) (*Shard, error)
}

// execShard резолвит шард по ID и выполняет Exec на роли, привязанной к r.
func execShard(
	ctx context.Context,
	r shardResolver,
	shardID ShardID,
	sql string,
	args ...any,
) (pgconn.CommandTag, error) {
	shard, err := r.ResolveID(shardID)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return shard.Exec(ctx, sql, args...)
}

// ExecShard выполняет запрос в шарде с указанным ID на роли клиента.
func (c *Client) ExecShard(ctx context.Context, shardID ShardID, sql string, args ...any) (pgconn.CommandTag, error) {
	return execShard(ctx, c, shardID, sql, args...)
}

// queryShard резолвит шард по ID и выполняет Query на роли, привязанной к r.
func queryShard(ctx context.Context, r shardResolver, shardID ShardID, sql string, args ...any) (pgx.Rows, error) {
	shard, err := r.ResolveID(shardID)
	if err != nil {
		return nil, err
	}
	return shard.Query(ctx, sql, args...)
}

// QueryShard выполняет запрос с чтением строк в шарде с указанным ID на роли клиента.
func (c *Client) QueryShard(ctx context.Context, shardID ShardID, sql string, args ...any) (pgx.Rows, error) {
	return queryShard(ctx, c, shardID, sql, args...)
}

// queryRowShard резолвит шард по ID и выполняет QueryRow на роли, привязанной к r.
func queryRowShard(ctx context.Context, r shardResolver, shardID ShardID, sql string, args ...any) pgx.Row {
	shard, err := r.ResolveID(shardID)
	if err != nil {
		return &errorRow{err: err}
	}
	return shard.QueryRow(ctx, sql, args...)
}

// QueryRowShard выполняет запрос одной строки в шарде с указанным ID на роли клиента.
func (c *Client) QueryRowShard(ctx context.Context, shardID ShardID, sql string, args ...any) pgx.Row {
	return queryRowShard(ctx, c, shardID, sql, args...)
}

// execPrehasher резолвит шард по ключу и выполняет Exec на роли, привязанной к r.
func execPrehasher(
	ctx context.Context,
	r shardResolver,
	key Prehasher,
	sql string,
	args ...any,
) (pgconn.CommandTag, error) {
	shard, err := r.ResolveKey(key)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return shard.Exec(ctx, sql, args...)
}

// ExecPrehasher выполняет запрос в шарде, вычисленном по ключу, на роли клиента.
func (c *Client) ExecPrehasher(ctx context.Context, key Prehasher, sql string, args ...any) (pgconn.CommandTag, error) {
	return execPrehasher(ctx, c, key, sql, args...)
}

// queryPrehasher резолвит шард по ключу и выполняет Query на роли, привязанной к r.
func queryPrehasher(ctx context.Context, r shardResolver, key Prehasher, sql string, args ...any) (pgx.Rows, error) {
	shard, err := r.ResolveKey(key)
	if err != nil {
		return nil, err
	}
	return shard.Query(ctx, sql, args...)
}

// QueryPrehasher выполняет запрос в шарде, вычисленном по ключу, на роли клиента.
func (c *Client) QueryPrehasher(ctx context.Context, key Prehasher, sql string, args ...any) (pgx.Rows, error) {
	return queryPrehasher(ctx, c, key, sql, args...)
}

// queryRowPrehasher резолвит шард по ключу и выполняет QueryRow на роли, привязанной к r.
func queryRowPrehasher(ctx context.Context, r shardResolver, key Prehasher, sql string, args ...any) pgx.Row {
	shard, err := r.ResolveKey(key)
	if err != nil {
		return &errorRow{err: err}
	}
	return shard.QueryRow(ctx, sql, args...)
}

// QueryRowPrehasher выполняет запрос одной строки в шарде, вычисленном по ключу, на роли клиента.
func (c *Client) QueryRowPrehasher(ctx context.Context, key Prehasher, sql string, args ...any) pgx.Row {
	return queryRowPrehasher(ctx, c, key, sql, args...)
}

// sendBatchShard резолвит шард по ID и отправляет батч на роли, привязанной к r.
func sendBatchShard(ctx context.Context, r shardResolver, shardID ShardID, b *pgx.Batch) pgx.BatchResults {
	shard, err := r.ResolveID(shardID)
	if err != nil {
		return &batchResultsWithError{err: err}
	}
	return shard.SendBatch(ctx, b)
}

// SendBatchShard отправляет батч в шард с указанным ID на роли клиента.
// Входной батч не модифицируется; при nil-батче результат вернёт ошибку "batch is nil".
func (c *Client) SendBatchShard(ctx context.Context, shardID ShardID, b *pgx.Batch) pgx.BatchResults {
	return sendBatchShard(ctx, c, shardID, b)
}
