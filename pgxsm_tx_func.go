package pgxsm

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// errNilTxFunc возвращается, если в callback-транзакцию передан nil вместо fn.
var errNilTxFunc = errors.New("func tx is nil")

// runInTx запускает begin, выполняет fn и завершает транзакцию:
// commit при успехе, rollback при ошибке или панике.
// Если rollback после ошибки fn тоже вернул ошибку, обе ошибки объединяются
// через errors.Join. Паника пробрасывается дальше после rollback.
func runInTx(
	ctx context.Context,
	begin func(context.Context) (pgx.Tx, error),
	fn func(pgx.Tx) error,
) error {
	if fn == nil {
		return errNilTxFunc
	}

	tx, err := begin(ctx)
	if err != nil {
		return err
	}

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			panic(p)
		}
	}()

	if err := fn(tx); err != nil {
		if rbErr := tx.Rollback(context.WithoutCancel(ctx)); rbErr != nil {
			return errors.Join(err, rbErr)
		}
		return err
	}

	return tx.Commit(ctx)
}

// BeginFunc выполняет fn в транзакции шарда.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (s *Shard) BeginFunc(ctx context.Context, fn func(pgx.Tx) error) error {
	return runInTx(ctx, s.Begin, fn)
}

// BeginTxFunc выполняет fn в транзакции шарда с указанными опциями.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (s *Shard) BeginTxFunc(ctx context.Context, txOptions pgx.TxOptions, fn func(pgx.Tx) error) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return s.BeginTx(ctx, txOptions)
	}, fn)
}

// beginShardFunc выполняет fn в транзакции шарда с указанным ID.
func beginShardFunc(
	ctx context.Context,
	r shardResolver,
	shardID ShardID,
	fn func(pgx.Tx) error,
) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return beginShard(ctx, r, shardID)
	}, fn)
}

// BeginShardFunc выполняет fn в транзакции шарда с указанным ID на роли клиента.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (c *Client) BeginShardFunc(ctx context.Context, shardID ShardID, fn func(pgx.Tx) error) error {
	return beginShardFunc(ctx, c, shardID, fn)
}

// beginTxShardFunc выполняет fn в транзакции шарда с указанным ID и опциями.
func beginTxShardFunc(
	ctx context.Context,
	r shardResolver,
	shardID ShardID,
	txOptions pgx.TxOptions,
	fn func(pgx.Tx) error,
) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return beginTxShard(ctx, r, shardID, txOptions)
	}, fn)
}

// BeginTxShardFunc выполняет fn в транзакции шарда с указанным ID и опциями на роли клиента.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (c *Client) BeginTxShardFunc(
	ctx context.Context,
	shardID ShardID,
	txOptions pgx.TxOptions,
	fn func(pgx.Tx) error,
) error {
	return beginTxShardFunc(ctx, c, shardID, txOptions, fn)
}

// beginPrehasherFunc выполняет fn в транзакции шарда, вычисленного по ключу.
func beginPrehasherFunc(
	ctx context.Context,
	r shardResolver,
	key Prehasher,
	fn func(pgx.Tx) error,
) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return beginPrehasher(ctx, r, key)
	}, fn)
}

// BeginPrehasherFunc выполняет fn в транзакции шарда, вычисленного по ключу, на роли клиента.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (c *Client) BeginPrehasherFunc(ctx context.Context, key Prehasher, fn func(pgx.Tx) error) error {
	return beginPrehasherFunc(ctx, c, key, fn)
}

// beginTxPrehasherFunc выполняет fn в транзакции шарда, вычисленного по ключу, с опциями.
func beginTxPrehasherFunc(
	ctx context.Context,
	r shardResolver,
	key Prehasher,
	txOptions pgx.TxOptions,
	fn func(pgx.Tx) error,
) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return beginTxPrehasher(ctx, r, key, txOptions)
	}, fn)
}

// BeginTxPrehasherFunc выполняет fn в транзакции шарда, вычисленного по ключу, с опциями на роли клиента.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (c *Client) BeginTxPrehasherFunc(
	ctx context.Context,
	key Prehasher,
	txOptions pgx.TxOptions,
	fn func(pgx.Tx) error,
) error {
	return beginTxPrehasherFunc(ctx, c, key, txOptions, fn)
}
