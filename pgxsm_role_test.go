package pgxsm_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxsm"
	"github.com/s-ilyin/pgxsm/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const testInvalidRole = pgxsm.ClusterRole(99)

func TestConfig_ValidateRoles(t *testing.T) {
	t.Parallel()

	t.Run("valid master with replicas", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{
			{
				ID:        0,
				Name:      "shard-1",
				MasterDSN: "postgres://user@localhost:5432/db",
				SyncDSN:   "postgres://user@localhost:5433/db",
				AsyncDSN:  "postgres://user@localhost:5434/db",
			},
			{ID: 1, Name: "shard-2", MasterDSN: "postgres://user@localhost:5432/db2"},
		}}
		require.NoError(t, cfg.Validate())
	})

	t.Run("whitespace sync DSN is invalid", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{
			{ID: 0, Name: "shard-1", MasterDSN: "postgres://localhost/db", SyncDSN: "   "},
		}}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "sync DSN empty")
	})

	t.Run("whitespace async DSN is invalid", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{
			{ID: 0, Name: "shard-1", MasterDSN: "postgres://localhost/db", AsyncDSN: " \t "},
		}}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "async DSN empty")
	})
}

func TestClient_WithRole(t *testing.T) {
	t.Parallel()

	t.Run("client role is master", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		require.Equal(t, pgxsm.RoleMaster, cm.Role())
	})

	t.Run("invalid role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		_, err := cm.WithRole(testInvalidRole)
		require.ErrorIs(t, err, pgxsm.ErrInvalidRole)
		require.Contains(t, err.Error(), testInvalidRole.String())
	})

	t.Run("sync and async roles configured", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		syncDB, err := cm.WithRole(pgxsm.RoleSync)
		require.NoError(t, err)
		require.NotSame(t, cm.Client, syncDB)
		require.Equal(t, pgxsm.RoleSync, syncDB.Role())
		require.Equal(t, pgxsm.RoleMaster, cm.Role())

		asyncDB, err := cm.WithRole(pgxsm.RoleAsync)
		require.NoError(t, err)
		require.Equal(t, pgxsm.RoleAsync, asyncDB.Role())

		masterDB, err := cm.WithRole(pgxsm.RoleMaster)
		require.NoError(t, err)
		require.Equal(t, pgxsm.RoleMaster, masterDB.Role())

		fromSync, err := syncDB.WithRole(pgxsm.RoleAsync)
		require.NoError(t, err)
		require.Equal(t, pgxsm.RoleAsync, fromSync.Role())
		require.Equal(t, pgxsm.RoleSync, syncDB.Role())
	})

	t.Run("role not configured for any shard", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{
			{ID: 0, Name: "shard-1", MasterDSN: "postgres://localhost/db1"},
			{ID: 1, Name: "shard-2", MasterDSN: "postgres://localhost/db2"},
		}}
		client := pgxsm.NewTestClient(cfg, nil)

		_, err := client.WithRole(pgxsm.RoleSync)
		require.ErrorIs(t, err, pgxsm.ErrRoleUnavailable)
		require.Contains(t, err.Error(), "sync")

		master, err := client.WithRole(pgxsm.RoleMaster)
		require.NoError(t, err)
		require.Equal(t, pgxsm.RoleMaster, master.Role())
	})

	t.Run("nil config does not panic for replica role", func(t *testing.T) {
		t.Parallel()
		client := pgxsm.NewTestClient(pgxsm.Config{}, nil)
		_, err := client.WithRole(pgxsm.RoleSync)
		require.ErrorIs(t, err, pgxsm.ErrRoleUnavailable)
	})
}

func TestWrapPool_Roles(t *testing.T) {
	t.Parallel()

	t.Run("returns pool per role and reports missing role", func(t *testing.T) {
		t.Parallel()
		master := mocks.NewPoolMock(t)
		syncPool := mocks.NewPoolMock(t)
		asyncPool := mocks.NewPoolMock(t)

		wp := pgxsm.NewWrapPoolForRolesTest(map[pgxsm.ClusterRole]map[pgxsm.ShardID]pgxsm.Pool{
			pgxsm.RoleMaster: {0: master},
			pgxsm.RoleSync:   {0: syncPool},
			pgxsm.RoleAsync:  {0: asyncPool},
		})

		gotMaster, err := wp.GetPool(0, pgxsm.RoleMaster)
		require.NoError(t, err)
		require.Same(t, master, gotMaster)

		gotSync, err := wp.GetPool(0, pgxsm.RoleSync)
		require.NoError(t, err)
		require.Same(t, syncPool, gotSync)

		gotAsync, err := wp.GetPool(0, pgxsm.RoleAsync)
		require.NoError(t, err)
		require.Same(t, asyncPool, gotAsync)

		// Роль не настроена для этого шарда — без fallback на мастер.
		_, err = wp.GetPool(1, pgxsm.RoleSync)
		require.ErrorIs(t, err, pgxsm.ErrRoleUnavailable)
		require.Contains(t, err.Error(), "1")
		require.Contains(t, err.Error(), "sync")

		_, err = wp.GetPool(0, testInvalidRole)
		require.ErrorIs(t, err, pgxsm.ErrInvalidRole)
	})

	t.Run("stats are separated by role", func(t *testing.T) {
		t.Parallel()
		master := mocks.NewPoolMock(t)
		syncPool := mocks.NewPoolMock(t)

		master.EXPECT().Stat().Return((*pgxpool.Stat)(nil)).Once()
		syncPool.EXPECT().Stat().Return((*pgxpool.Stat)(nil)).Once()

		wp := pgxsm.NewWrapPoolForRolesTest(map[pgxsm.ClusterRole]map[pgxsm.ShardID]pgxsm.Pool{
			pgxsm.RoleMaster: {0: master},
			pgxsm.RoleSync:   {0: syncPool},
		})

		masterStats := wp.Stats()
		require.Len(t, masterStats, 1)
		require.Contains(t, masterStats, pgxsm.ShardID(0))

		syncStats := wp.StatsForRole(pgxsm.RoleSync)
		require.Len(t, syncStats, 1)
		require.Contains(t, syncStats, pgxsm.ShardID(0))

		require.Empty(t, wp.StatsForRole(pgxsm.RoleAsync))
		require.Empty(t, wp.StatsForRole(testInvalidRole))
	})

	t.Run("close closes all role pools and rejects all roles", func(t *testing.T) {
		t.Parallel()
		master := mocks.NewPoolMock(t)
		syncPool := mocks.NewPoolMock(t)
		asyncPool := mocks.NewPoolMock(t)

		master.EXPECT().Close().Once()
		syncPool.EXPECT().Close().Once()
		asyncPool.EXPECT().Close().Once()

		wp := pgxsm.NewWrapPoolForRolesTest(map[pgxsm.ClusterRole]map[pgxsm.ShardID]pgxsm.Pool{
			pgxsm.RoleMaster: {0: master},
			pgxsm.RoleSync:   {0: syncPool},
			pgxsm.RoleAsync:  {0: asyncPool},
		})
		wp.Close()

		for _, role := range []pgxsm.ClusterRole{pgxsm.RoleMaster, pgxsm.RoleSync, pgxsm.RoleAsync} {
			_, err := wp.GetPool(0, role)
			require.ErrorIs(t, err, pgxsm.ErrClientClosed)
			require.Empty(t, wp.StatsForRole(role))
		}
		require.Nil(t, pgxsm.WrapPoolRolePoolsForTest(wp, pgxsm.RoleSync))
	})
}

func TestClientWithRole_ShardOperations(t *testing.T) {
	t.Parallel()

	t.Run("resolve and exec use role pool and observer sees role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)

		syncDB, err := cm.WithRole(pgxsm.RoleSync)
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().
			GetPool(pgxsm.ShardID(0), pgxsm.RoleSync).
			Return(cm.poolMock, nil).
			Once()
		cm.poolMock.EXPECT().
			Exec(mock.Anything, `INSERT INTO users (name) VALUES ($1)`, mock.Anything).
			Return(pgconn.NewCommandTag("INSERT 1"), nil).
			Once()

		s, err := syncDB.ResolveID(0)
		require.NoError(t, err)
		require.Equal(t, pgxsm.RoleSync, s.Role())

		tag, err := s.Exec(t.Context(), `INSERT INTO users (name) VALUES ($1)`, "Alice")
		require.NoError(t, err)
		require.Equal(t, "INSERT 1", tag.String())

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxsm.OperationInfo{
			Operation: pgxsm.OpExec,
			ShardID:   0,
			ShardName: "shard-1",
			Role:      pgxsm.RoleSync,
		}, events[0].info)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("role convenience methods use selected role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxsm.RoleSync)
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().
			GetPool(pgxsm.ShardID(0), pgxsm.RoleSync).
			Return(cm.poolMock, nil).
			Once()
		cm.poolMock.EXPECT().
			Exec(mock.Anything, `UPDATE users SET name = $1`, mock.Anything).
			Return(pgconn.NewCommandTag("UPDATE 1"), nil).
			Once()

		tag, err := syncDB.ExecShard(t.Context(), 0, `UPDATE users SET name = $1`, "Bob")
		require.NoError(t, err)
		require.Equal(t, "UPDATE 1", tag.String())
	})

	t.Run("tx and nested tx keep role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)

		syncDB, err := cm.WithRole(pgxsm.RoleSync)
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().
			GetPool(pgxsm.ShardID(1), pgxsm.RoleSync).
			Return(cm.poolMock, nil).
			Once()
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()

		tx, err := syncDB.BeginShard(t.Context(), 1)
		require.NoError(t, err)
		o.reset()

		cm.pgxTxMock.EXPECT().
			Exec(mock.Anything, `UPDATE users SET name = $1`, mock.Anything).
			Return(pgconn.NewCommandTag("UPDATE 1"), nil).
			Once()
		_, err = tx.Exec(t.Context(), `UPDATE users SET name = $1`, "Alice")
		require.NoError(t, err)

		cm.pgxTxMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		nested, err := tx.Begin(t.Context())
		require.NoError(t, err)
		require.NotNil(t, nested)

		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil).Once()
		require.NoError(t, tx.Commit(t.Context()))

		events := o.snapshot()
		require.Len(t, events, 3)
		for _, ev := range events {
			require.Equal(t, pgxsm.RoleSync, ev.info.Role)
			require.Equal(t, "shard-2", ev.info.ShardName)
			require.Equal(t, pgxsm.ShardID(1), ev.info.ShardID)
		}
		require.Equal(t, pgxsm.OpExec, events[0].info.Operation)
		require.Equal(t, pgxsm.OpBegin, events[1].info.Operation)
		require.Equal(t, pgxsm.OpCommit, events[2].info.Operation)
	})

	t.Run("callback transaction uses selected role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		asyncDB, err := cm.WithRole(pgxsm.RoleAsync)
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().
			GetPool(pgxsm.ShardID(0), pgxsm.RoleAsync).
			Return(cm.poolMock, nil).
			Once()
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil).Once()

		err = asyncDB.BeginShardFunc(t.Context(), 0, func(tx pgx.Tx) error {
			require.NotNil(t, tx)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("missing role on shard returns ErrRoleUnavailable", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxsm.RoleSync)
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().
			GetPool(pgxsm.ShardID(2), pgxsm.RoleSync).
			Return(nil, pgxsm.ErrRoleUnavailable).
			Once()

		_, err = syncDB.ResolveID(2)
		require.ErrorIs(t, err, pgxsm.ErrRoleUnavailable)
	})

	t.Run("nil key is rejected", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxsm.RoleSync)
		require.NoError(t, err)

		_, err = syncDB.ResolveKey(nil)
		require.Error(t, err)
	})
}

type roleFakeRunner struct {
	*fakeRunner
	role pgxsm.ClusterRole
}

func (r *roleFakeRunner) Role() pgxsm.ClusterRole { return r.role }

func TestClientWithRole_BulkOperations(t *testing.T) {
	t.Parallel()

	t.Run("WithRole client implements BatchRunner and uses role pool", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxsm.RoleSync)
		require.NoError(t, err)

		item := testPrehasher("sync-bulk-item")
		shardID, err := cm.ShardForKey(item.Prehash())
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().
			GetPool(shardID, pgxsm.RoleSync).
			Return(nil, assert.AnError).
			Once()

		result, err := pgxsm.Exec(
			t.Context(),
			syncDB,
			[]testPrehasher{item},
			func(p testPrehasher) []byte { return p.Prehash() },
			func(testPrehasher) (string, []any) {
				return `INSERT INTO users (name) VALUES ($1)`, []any{"Alice"}
			},
		)
		require.Error(t, err)
		require.NotNil(t, result)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, pgxsm.RoleSync, result.BatchResults[shardID].Role)
		require.ErrorIs(t, result.BatchResults[shardID].Err, assert.AnError)

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 1)
		require.Equal(t, pgxsm.RoleSync, multi.Errs[0].Role)
		require.Contains(t, multi.Errs[0].Error(), "(sync):")

		cm.wrapPoolMock.AssertNotCalled(t, "GetPool", shardID, pgxsm.RoleMaster)
	})

	t.Run("batch and query errors carry role", func(t *testing.T) {
		t.Parallel()

		t.Run("Exec", func(t *testing.T) {
			t.Parallel()
			db := &roleFakeRunner{fakeRunner: newFakeRunner(t, "shard-1"), role: pgxsm.RoleSync}
			db.run = func(context.Context, pgxsm.ShardID, []queuedQuery, func(pgx.BatchResults, int) error) error {
				return assert.AnError
			}

			result, err := pgxsm.Exec(
				t.Context(),
				db,
				[]string{"1", "2"},
				func(s string) []byte { return []byte(s) },
				func(string) (string, []any) { return "SELECT 1", nil },
			)
			require.Error(t, err)
			require.NotNil(t, result)
			require.Equal(t, pgxsm.RoleSync, result.BatchResults[0].Role)

			var shardErr *pgxsm.ShardError
			require.ErrorAs(t, err, &shardErr)
			require.Equal(t, pgxsm.RoleSync, shardErr.Role)
			require.Contains(t, err.Error(), "shard shard-1 (sync):")
			require.ErrorIs(t, err, assert.AnError)
		})

		t.Run("Query", func(t *testing.T) {
			t.Parallel()
			db := &roleFakeRunner{fakeRunner: newFakeRunner(t, "shard-1"), role: pgxsm.RoleAsync}
			db.run = func(context.Context, pgxsm.ShardID, []queuedQuery, func(pgx.BatchResults, int) error) error {
				return assert.AnError
			}

			_, err := pgxsm.Query(
				t.Context(),
				db,
				[]string{"1"},
				func(s string) []byte { return []byte(s) },
				func(string) (string, []any) { return "SELECT 1", nil },
				func(pgx.Rows) (string, error) { return "", nil },
			)
			require.Error(t, err)

			var shardErr *pgxsm.ShardError
			require.ErrorAs(t, err, &shardErr)
			require.Equal(t, pgxsm.RoleAsync, shardErr.Role)
			require.Contains(t, err.Error(), "shard shard-1 (async):")
		})

		t.Run("ForEachRow", func(t *testing.T) {
			t.Parallel()
			db := &roleFakeRunner{fakeRunner: newFakeRunner(t, "shard-1"), role: pgxsm.RoleAsync}
			db.run = func(context.Context, pgxsm.ShardID, []queuedQuery, func(pgx.BatchResults, int) error) error {
				return assert.AnError
			}

			_, err := pgxsm.ForEachRow(
				t.Context(),
				db,
				func(pgx.Rows) (string, error) { return "", nil },
				"SELECT 1",
			)
			require.Error(t, err)

			var shardErr *pgxsm.ShardError
			require.ErrorAs(t, err, &shardErr)
			require.Equal(t, pgxsm.RoleAsync, shardErr.Role)
			require.Contains(t, err.Error(), "shard shard-1 (async):")
		})
	})
}

func TestClient_PingRole(t *testing.T) {
	t.Parallel()

	t.Run("invalid role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		err := cm.PingRole(t.Context(), testInvalidRole)
		require.ErrorIs(t, err, pgxsm.ErrInvalidRole)
	})

	t.Run("success observes role per shard", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)

		pools := []*mocks.PoolMock{
			cm.poolMock,
			mocks.NewPoolMock(t),
			mocks.NewPoolMock(t),
			mocks.NewPoolMock(t),
		}
		for id, pool := range pools {
			cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(id), pgxsm.RoleSync).Return(pool, nil).Once()
			pool.EXPECT().Ping(mock.Anything).Return(nil).Once()
		}

		require.NoError(t, cm.PingRole(t.Context(), pgxsm.RoleSync))

		events := o.snapshot()
		require.Len(t, events, 4)
		for _, ev := range events {
			require.Equal(t, pgxsm.OpPing, ev.info.Operation)
			require.Equal(t, pgxsm.RoleSync, ev.info.Role)
			require.NoError(t, ev.err)
			require.Equal(t, 1, ev.finishes)
		}
	})

	t.Run("WithRole client Ping reports unconfigured shard with role", func(t *testing.T) {
		t.Parallel()
		pool := mocks.NewPoolMock(t)
		pool.EXPECT().Ping(mock.Anything).Return(nil).Once()

		wp := pgxsm.NewWrapPoolForRolesTest(map[pgxsm.ClusterRole]map[pgxsm.ShardID]pgxsm.Pool{
			pgxsm.RoleSync: {0: pool},
		})
		cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{
			{ID: 0, Name: "shard-1", MasterDSN: "postgres://localhost/db1", SyncDSN: "postgres://localhost/db1s"},
			{ID: 1, Name: "shard-2", MasterDSN: "postgres://localhost/db2", SyncDSN: "postgres://localhost/db2s"},
		}}
		client := pgxsm.NewTestClient(cfg, wp)
		syncDB, err := client.WithRole(pgxsm.RoleSync)
		require.NoError(t, err)

		err = syncDB.Ping(t.Context())
		require.Error(t, err)
		require.ErrorIs(t, err, pgxsm.ErrRoleUnavailable)

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Shards(), 1)
		require.ErrorIs(t, multi.Shards()[1], pgxsm.ErrRoleUnavailable)

		var shardErr *pgxsm.ShardError
		require.ErrorAs(t, err, &shardErr)
		require.Equal(t, "shard-2", shardErr.ShardName)
		require.Equal(t, pgxsm.ShardID(1), shardErr.ShardID)
		require.Equal(t, pgxsm.RoleSync, shardErr.Role)
		require.Contains(t, shardErr.Error(), "shard shard-2 (sync):")
	})
}

func TestClient_StatsForRole(t *testing.T) {
	t.Parallel()

	t.Run("client delegates role stats to pool manager", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		wantMaster := map[pgxsm.ShardID]*pgxpool.Stat{0: nil}
		wantSync := map[pgxsm.ShardID]*pgxpool.Stat{1: nil}

		cm.wrapPoolMock.EXPECT().StatsForRole(pgxsm.RoleMaster).Return(wantMaster).Once()
		require.Equal(t, wantMaster, cm.Stats())

		cm.wrapPoolMock.EXPECT().StatsForRole(pgxsm.RoleSync).Return(wantSync).Once()
		require.Equal(t, wantSync, cm.StatsForRole(pgxsm.RoleSync))

		require.Empty(t, cm.StatsForRole(testInvalidRole))
	})

	t.Run("WithRole client Stats returns stats of its role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		asyncDB, err := cm.WithRole(pgxsm.RoleAsync)
		require.NoError(t, err)

		want := map[pgxsm.ShardID]*pgxpool.Stat{0: nil}
		cm.wrapPoolMock.EXPECT().StatsForRole(pgxsm.RoleAsync).Return(want).Once()
		require.Equal(t, want, asyncDB.Stats())
	})
}

func TestClientWithRole_SharedLifecycle(t *testing.T) {
	t.Parallel()

	t.Run("shutdown root closes role views", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxsm.RoleSync)
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
		require.Equal(t, pgxsm.StateClosed, cm.State())
		require.Equal(t, pgxsm.StateClosed, syncDB.State())
		require.Equal(t, 0, syncDB.InFlight())

		_, err = syncDB.ResolveID(0)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)

		err = syncDB.Ping(t.Context())
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)

		_, err = syncDB.ResolveKey(testPrehasher("key"))
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
	})

	t.Run("shutdown role view closes shared client", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		asyncDB, err := cm.WithRole(pgxsm.RoleAsync)
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, asyncDB.Shutdown(t.Context()))
		require.Equal(t, pgxsm.StateClosed, cm.State())

		_, err = cm.ResolveID(0)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)

		err = asyncDB.Ping(t.Context())
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
	})
}

func TestClusterRole_String(t *testing.T) {
	t.Parallel()

	require.Equal(t, "master", pgxsm.RoleMaster.String())
	require.Equal(t, "sync", pgxsm.RoleSync.String())
	require.Equal(t, "async", pgxsm.RoleAsync.String())
	require.Equal(t, "ClusterRole(99)", testInvalidRole.String())
	require.Equal(t, pgxsm.RoleMaster, pgxsm.ClusterRole(0))
}

func TestShardError_RoleFormatting(t *testing.T) {
	t.Parallel()

	root := errors.New("boom")
	require.Equal(t, "shard shard-1 (sync): boom", (&pgxsm.ShardError{
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleSync,
		Err:       root,
	}).Error())
	require.Equal(t, "shard shard-1 (async): boom", (&pgxsm.ShardError{
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleAsync,
		Err:       root,
	}).Error())
	require.Equal(t, "shard shard-1: boom", (&pgxsm.ShardError{
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleMaster,
		Err:       root,
	}).Error())
}
