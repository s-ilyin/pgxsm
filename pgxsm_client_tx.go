package pgxsm

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// beginPrehasher резолвит шард по ключу и открывает транзакцию на роли,
// привязанной к r.
func beginPrehasher(ctx context.Context, r shardResolver, key Prehasher) (pgx.Tx, error) {
	shard, err := r.ResolveKey(key)
	if err != nil {
		return nil, err
	}
	return shard.Begin(ctx)
}

// BeginPrehasher начинает транзакцию в шарде, вычисленном по ключу, на роли клиента.
func (c *Client) BeginPrehasher(ctx context.Context, key Prehasher) (pgx.Tx, error) {
	return beginPrehasher(ctx, c, key)
}

// beginTxPrehasher резолвит шард по ключу и открывает транзакцию с опциями
// на роли, привязанной к r.
func beginTxPrehasher(ctx context.Context, r shardResolver, key Prehasher, txOptions pgx.TxOptions) (pgx.Tx, error) {
	shard, err := r.ResolveKey(key)
	if err != nil {
		return nil, err
	}
	return shard.BeginTx(ctx, txOptions)
}

// BeginTxPrehasher начинает транзакцию с опциями в шарде, вычисленном по ключу, на роли клиента.
func (c *Client) BeginTxPrehasher(ctx context.Context, key Prehasher, txOptions pgx.TxOptions) (pgx.Tx, error) {
	return beginTxPrehasher(ctx, c, key, txOptions)
}

// beginShard резолвит шард по ID и открывает транзакцию на роли, привязанной к r.
func beginShard(ctx context.Context, r shardResolver, shardID ShardID) (pgx.Tx, error) {
	shard, err := r.ResolveID(shardID)
	if err != nil {
		return nil, err
	}
	return shard.Begin(ctx)
}

// BeginShard начинает транзакцию в шарде с указанным ID на роли клиента.
func (c *Client) BeginShard(ctx context.Context, shardID ShardID) (pgx.Tx, error) {
	return beginShard(ctx, c, shardID)
}

// beginTxShard резолвит шард по ID и открывает транзакцию с опциями
// на роли, привязанной к r.
func beginTxShard(ctx context.Context, r shardResolver, shardID ShardID, txOptions pgx.TxOptions) (pgx.Tx, error) {
	shard, err := r.ResolveID(shardID)
	if err != nil {
		return nil, err
	}
	return shard.BeginTx(ctx, txOptions)
}

// BeginTxShard начинает транзакцию с опциями в шарде с указанным ID на роли клиента.
func (c *Client) BeginTxShard(ctx context.Context, shardID ShardID, txOptions pgx.TxOptions) (pgx.Tx, error) {
	return beginTxShard(ctx, c, shardID, txOptions)
}
