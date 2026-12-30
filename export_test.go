package pgxsm

import (
	"github.com/jackc/pgx/v5"
)

// Файл содержит только тестовые хелперы (компилируется лишь при go test).
// Они позволяют внешним тестам package pgxsm_test работать с внутренними
// деталями клиента без импорта пакета pgxsm из пакета mocks.

// NewTestClient создаёт Client без реальных пулов для тестов.
func NewTestClient(cfg Config, wrapPool WrapPool) *Client {
	router, _ := NewRouter(cfg.Shards)
	shardNames := make(map[ShardID]string, len(cfg.Shards))
	for _, shard := range cfg.Shards {
		shardNames[shard.ID] = shard.Name
	}
	return &Client{
		config:      &cfg,
		router:      router,
		shardNames:  shardNames,
		wrapPool:    wrapPool,
		concurrency: 2,
		lifecycle:   &clientLifecycle{},
	}
}

// SetBatchTxForTest устанавливает batchTx для тестов.
func SetBatchTxForTest(c *Client, enabled bool) {
	c.batchTx = enabled
}

// BatchTxForTest возвращает значение batchTx для тестов.
func BatchTxForTest(c *Client) bool {
	return c.batchTx
}

// PoolOptionsForTest возвращает применённые PoolOption для тестов.
func PoolOptionsForTest(c *Client) []PoolOption {
	return c.poolOpts
}

// GetPoolByShardForTest вызывает внутренний getPoolByShard.
func GetPoolByShardForTest(c *Client, shardID ShardID) (Pool, error) {
	return c.getPoolByShard(shardID)
}

// NewWrapTxForTest создаёт wrapTx для тестов.
func NewWrapTxForTest(tx pgx.Tx, shardID ShardID, shardName string, client *Client) pgx.Tx {
	return &wrapTx{
		tx:        tx,
		client:    client,
		shardID:   shardID,
		shardName: shardName,
		role:      RoleMaster,
	}
}

// UnwrapTxForTest возвращает внутреннюю транзакцию, ID и имя шарда wrapTx.
func UnwrapTxForTest(tx pgx.Tx) (pgx.Tx, ShardID, string, bool) {
	w, ok := tx.(*wrapTx)
	if !ok {
		return nil, 0, "", false
	}
	return w.tx, w.shardID, w.shardName, true
}

// NewWrapPoolForTest создаёт wrapPool с заданными мастер-пулами для тестов.
func NewWrapPoolForTest(pools map[ShardID]Pool) WrapPool {
	return &wrapPool{pools: masterPoolMap(pools)}
}

// NewWrapPoolForRolesTest создаёт wrapPool с пулами для нескольких ролей.
func NewWrapPoolForRolesTest(pools map[ClusterRole]map[ShardID]Pool) WrapPool {
	all := make(map[poolKey]Pool)
	for role, byShard := range pools {
		for shard, pool := range byShard {
			all[poolKey{shard: shard, role: role}] = pool
		}
	}
	return &wrapPool{pools: all}
}

func masterPoolMap(pools map[ShardID]Pool) map[poolKey]Pool {
	out := make(map[poolKey]Pool, len(pools))
	for shard, pool := range pools {
		out[poolKey{shard: shard, role: RoleMaster}] = pool
	}
	return out
}

// WrapPoolPoolsForTest возвращает карту мастер-пулов wrapPool для тестов.
func WrapPoolPoolsForTest(wp WrapPool) map[ShardID]Pool {
	p, ok := wp.(*wrapPool)
	if !ok || p.pools == nil {
		return nil
	}
	out := make(map[ShardID]Pool)
	for key, pool := range p.pools {
		if key.role == RoleMaster {
			out[key.shard] = pool
		}
	}
	return out
}

// WrapPoolRolePoolsForTest возвращает карту пулов роли wrapPool для тестов.
func WrapPoolRolePoolsForTest(wp WrapPool, role ClusterRole) map[ShardID]Pool {
	p, ok := wp.(*wrapPool)
	if !ok || p.pools == nil {
		return nil
	}
	out := make(map[ShardID]Pool)
	for key, pool := range p.pools {
		if key.role == role {
			out[key.shard] = pool
		}
	}
	return out
}

// CloneConfigForTest возвращает глубокую копию конфига для тестов.
func CloneConfigForTest(cfg Config) Config {
	return cfg.clone()
}

// NewErrorRowForTest создаёт pgx.Row с заданной ошибкой для тестов.
func NewErrorRowForTest(err error) pgx.Row {
	return &errorRow{err: err}
}

// NewRouterForTest создаёт Router для тестов.
func NewRouterForTest(shards []ShardSpec) (*Router, error) {
	return NewRouter(shards)
}
