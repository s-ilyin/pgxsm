package pgxsm_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientResolve(t *testing.T) {
	t.Parallel()

	t.Run("ResolveID returns shard handle", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(1), pgxsm.RoleMaster).Return(cm.poolMock, nil)

		s, err := cm.ResolveID(1)
		require.NoError(t, err)
		require.Equal(t, pgxsm.ShardID(1), s.ID())
		require.Equal(t, "shard-2", s.Name())
		require.Equal(t, pgxsm.RoleMaster, s.Role())
	})

	t.Run("ResolveID unknown shard", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.ResolveID(99)
		require.Error(t, err)
		require.Contains(t, err.Error(), "shard 99 not found")
	})

	t.Run("ResolveID pool error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(nil, assert.AnError)

		_, err := cm.ResolveID(0)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("ResolveKey routes by rendezvous", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		key := testPrehasher("user_key")
		shardID, err := cm.ShardForKey(key.Prehash())
		require.NoError(t, err)
		cm.wrapPoolMock.EXPECT().GetPool(shardID, pgxsm.RoleMaster).Return(cm.poolMock, nil)

		s, err := cm.ResolveKey(key)
		require.NoError(t, err)
		require.Equal(t, shardID, s.ID())
		name, err := cm.ShardName(shardID)
		require.NoError(t, err)
		require.Equal(t, name, s.Name())
	})

	t.Run("ResolveKey nil key", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.ResolveKey(nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "prehasher key is nil")
	})

	t.Run("ResolveID when client closed", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))

		_, err := cm.ResolveID(0)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
	})

	t.Run("ResolveKey when client closed", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))

		_, err := cm.ResolveKey(testPrehasher("key"))
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
	})
}

func TestClientShardMetadata(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	require.Equal(t, []pgxsm.ShardID{0, 1, 2, 3}, cm.Shards())

	name, err := cm.ShardName(2)
	require.NoError(t, err)
	require.Equal(t, "shard-3", name)

	_, err = cm.ShardName(99)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not found")

	require.Equal(t, pgxsm.RoleMaster, cm.Role())
	require.Equal(t, 2, cm.Concurrency())
}

func TestClientShardMetadata_NilRouter(t *testing.T) {
	t.Parallel()

	c := pgxsm.NewTestClient(pgxsm.Config{}, nil)
	require.Nil(t, c.Shards())
	_, err := c.ShardForKey([]byte("key"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "no shards")

	_, err = c.ShardName(0)
	require.Error(t, err)
}

func TestClient_getPoolByShard(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)

		pool, err := pgxsm.GetPoolByShardForTest(cm.Client, 0)
		require.NoError(t, err)
		require.Same(t, cm.poolMock, pool)
	})

	t.Run("unknown shard", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		pool, err := pgxsm.GetPoolByShardForTest(cm.Client, 9)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not found")
		require.Nil(t, pool)
	})

	t.Run("pool error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(nil, assert.AnError)

		pool, err := pgxsm.GetPoolByShardForTest(cm.Client, 0)
		require.ErrorIs(t, err, assert.AnError)
		require.Nil(t, pool)
	})
}

func TestClientOptions(t *testing.T) {
	t.Parallel()

	t.Run("WithConcurrency sets concurrency", func(t *testing.T) {
		t.Parallel()
		c := pgxsm.NewTestClient(*testConfig(), nil)
		pgxsm.WithConcurrency(8)(c)
		require.Equal(t, 8, c.Concurrency())

		pgxsm.WithConcurrency(0)(c)
		pgxsm.WithConcurrency(-1)(c)
		require.Equal(t, 8, c.Concurrency())
	})

	t.Run("WithBatchTx enables and disables batch tx", func(t *testing.T) {
		t.Parallel()
		c := pgxsm.NewTestClient(*testConfig(), nil)

		pgxsm.WithBatchTx(true)(c)
		require.True(t, pgxsm.BatchTxForTest(c))

		pgxsm.WithBatchTx(false)(c)
		require.False(t, pgxsm.BatchTxForTest(c))
	})

	t.Run("WithPoolOptions appends options", func(t *testing.T) {
		t.Parallel()
		c := pgxsm.NewTestClient(*testConfig(), nil)

		opt1 := func(_ *pgxpool.Config) {}
		opt2 := func(_ *pgxpool.Config) {}
		pgxsm.WithPoolOptions(opt1)(c)
		pgxsm.WithPoolOptions(opt2)(c)

		require.Len(t, pgxsm.PoolOptionsForTest(c), 2)
	})
}

func TestDefaultConcurrency(t *testing.T) {
	t.Parallel()

	require.Equal(t, 1, pgxsm.DefaultConcurrency(1))
	require.Equal(t, 3, pgxsm.DefaultConcurrency(3))
	require.Equal(t, 4, pgxsm.DefaultConcurrency(4))
	got := pgxsm.DefaultConcurrency(100)
	require.GreaterOrEqual(t, got, 4)
	require.LessOrEqual(t, got, 8)
}

func TestClient_Stats(t *testing.T) {
	t.Parallel()

	t.Run("Stats delegates to master role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		want := map[pgxsm.ShardID]*pgxpool.Stat{0: {}}
		cm.wrapPoolMock.EXPECT().StatsForRole(pgxsm.RoleMaster).Return(want)

		require.Equal(t, want, cm.Stats())
	})

	t.Run("StatsForRole delegates", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		want := map[pgxsm.ShardID]*pgxpool.Stat{1: {}}
		cm.wrapPoolMock.EXPECT().StatsForRole(pgxsm.RoleSync).Return(want)

		require.Equal(t, want, cm.StatsForRole(pgxsm.RoleSync))
	})

	t.Run("invalid role returns empty map", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		require.Empty(t, cm.StatsForRole(pgxsm.ClusterRole(99)))
	})

	t.Run("nil wrap pool returns empty map", func(t *testing.T) {
		t.Parallel()
		c := pgxsm.NewTestClient(*testConfig(), nil)
		require.Empty(t, c.Stats())
	})
}
