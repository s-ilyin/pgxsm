//go:build pgxsm_integration

package pgxsm_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func TestClient_Transaction(t *testing.T) {
	env := newTestEnv(t)

	t.Run("commit", func(t *testing.T) {
		env.reset(t)

		u := usersForShard(t, "tx-commit", shard1ID, 1)[0]
		env.insert(t, shard1ID, u)

		tx, err := env.client.BeginShard(t.Context(), shard1ID)
		require.NoError(t, err)
		require.Equal(t, 1, env.client.InFlight())
		defer func() { _ = tx.Rollback(t.Context()) }()

		updated := u
		updated.Name = "updated"
		updated.Age = 99
		_, err = tx.Exec(t.Context(), updateUserSQL, updated.Name, updated.Age, string(u.ID))
		require.NoError(t, err)
		require.Equal(t, 1, env.client.InFlight())

		var (
			rawID string
			got   testUser
		)
		err = tx.QueryRow(t.Context(), selectUserSQL, string(u.ID)).
			Scan(&rawID, &got.Name, &got.Age)
		require.NoError(t, err)
		got.ID = testKey(rawID)
		require.Equal(t, updated, got)

		require.NoError(t, tx.Commit(t.Context()))
		require.Equal(t, updated, env.mustGetUser(t, shard1ID, u.ID))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("rollback", func(t *testing.T) {
		env.reset(t)

		u := usersForShard(t, "tx-rollback", shard1ID, 1)[0]
		env.insert(t, shard1ID, u)

		tx, err := env.client.BeginShard(t.Context(), shard1ID)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), `UPDATE users SET name = $1 WHERE id = $2`,
			"rolled-back", string(u.ID))
		require.NoError(t, err)

		require.NoError(t, tx.Rollback(t.Context()))
		require.Equal(t, u, env.mustGetUser(t, shard1ID, u.ID))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("isolation between shards", func(t *testing.T) {
		env.reset(t)

		// Один и тот же id в двух шардах (разные базы данных).
		key := testKey("tx-isolation")
		u1 := testUser{ID: key, Name: "shard-1", Age: 10}
		u2 := testUser{ID: key, Name: "shard-2", Age: 20}
		env.insert(t, shard1ID, u1)
		env.insert(t, shard2ID, u2)

		tx, err := env.client.BeginShard(t.Context(), shard1ID)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), `UPDATE users SET name = $1 WHERE id = $2`,
			"changed", string(key))
		require.NoError(t, err)
		require.NoError(t, tx.Commit(t.Context()))

		got1 := env.mustGetUser(t, shard1ID, key)
		got2 := env.mustGetUser(t, shard2ID, key)
		require.Equal(t, "changed", got1.Name)
		require.Equal(t, u2, got2)
	})

	t.Run("read only transaction rejects writes", func(t *testing.T) {
		env.reset(t)

		u := usersForShard(t, "tx-readonly", shard1ID, 1)[0]
		tx, err := env.client.BeginTxShard(t.Context(), shard1ID, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.Error(t, err)
		require.Equal(t, "25006", pgxsm.SQLState(err))
		require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))

		require.NoError(t, tx.Rollback(t.Context()))
		env.assertUserAbsent(t, shard1ID, u.ID)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("nested savepoint rollback", func(t *testing.T) {
		env.reset(t)

		outer := usersForShard(t, "tx-savepoint-outer", shard1ID, 1)[0]
		inner := usersForShard(t, "tx-savepoint-inner", shard1ID, 1)[0]

		tx, err := env.client.BeginShard(t.Context(), shard1ID)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(outer.ID), outer.Name, outer.Age)
		require.NoError(t, err)

		sub, err := tx.Begin(t.Context())
		require.NoError(t, err)
		_, err = sub.Exec(t.Context(), insertUserSQL, string(inner.ID), inner.Name, inner.Age)
		require.NoError(t, err)
		require.NoError(t, sub.Rollback(t.Context()))

		require.NoError(t, tx.Commit(t.Context()))
		require.Equal(t, outer, env.mustGetUser(t, shard1ID, outer.ID))
		env.assertUserAbsent(t, shard1ID, inner.ID)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("nested savepoint commit", func(t *testing.T) {
		env.reset(t)

		outer := usersForShard(t, "tx-savepoint-commit-outer", shard1ID, 1)[0]
		inner := usersForShard(t, "tx-savepoint-commit-inner", shard1ID, 1)[0]

		tx, err := env.client.BeginShard(t.Context(), shard1ID)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(outer.ID), outer.Name, outer.Age)
		require.NoError(t, err)

		sub, err := tx.Begin(t.Context())
		require.NoError(t, err)
		_, err = sub.Exec(t.Context(), insertUserSQL, string(inner.ID), inner.Name, inner.Age)
		require.NoError(t, err)
		require.NoError(t, sub.Commit(t.Context()))

		require.NoError(t, tx.Commit(t.Context()))
		require.Equal(t, outer, env.mustGetUser(t, shard1ID, outer.ID))
		require.Equal(t, inner, env.mustGetUser(t, shard1ID, inner.ID))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("BeginPrehasher commits", func(t *testing.T) {
		env.reset(t)

		u := usersForShard(t, "tx-begin-prehasher", shard2ID, 1)[0]
		tx, err := env.client.BeginPrehasher(t.Context(), u.ID)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(t.Context()))

		require.Equal(t, u, env.mustGetUser(t, shard2ID, u.ID))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("BeginTxPrehasher commits", func(t *testing.T) {
		env.reset(t)

		u := usersForShard(t, "tx-begin-tx-prehasher", shard2ID, 1)[0]
		tx, err := env.client.BeginTxPrehasher(t.Context(), u.ID,
			pgx.TxOptions{IsoLevel: pgx.Serializable})
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(t.Context()))

		require.Equal(t, u, env.mustGetUser(t, shard2ID, u.ID))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("nil key for BeginPrehasher", func(t *testing.T) {
		env.reset(t)

		_, err := env.client.BeginPrehasher(t.Context(), nil)
		require.ErrorContains(t, err, "prehasher key is nil")

		_, err = env.client.BeginTxPrehasher(t.Context(), nil, pgx.TxOptions{})
		require.ErrorContains(t, err, "prehasher key is nil")
		require.Equal(t, 0, env.client.InFlight())
	})
}

func TestClient_TransactionStatementTimeout(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	tx, err := env.client.BeginShard(t.Context(), shard1ID)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(t.Context()) }()

	_, err = tx.Exec(t.Context(), `SET LOCAL statement_timeout = '50ms'`)
	require.NoError(t, err)

	_, err = tx.Exec(t.Context(), slowExecSQL(1))
	require.Error(t, err)
	require.Equal(t, "57014", pgxsm.SQLState(err))
	require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
	require.False(t, pgxsm.IsRetryable(err))

	require.NoError(t, tx.Rollback(t.Context()))
	require.Equal(t, 0, env.client.InFlight())

	// Пул возвращён в рабочее состояние: следующая операция успешна.
	u := usersForShard(t, "tx-after-timeout", shard1ID, 1)[0]
	_, err = env.client.ExecShard(t.Context(), shard1ID, insertUserSQL,
		string(u.ID), u.Name, u.Age)
	require.NoError(t, err)
	require.Equal(t, u, env.mustGetUser(t, shard1ID, u.ID))
}

func TestClient_TransactionContextDeadline(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	tx, err := env.client.BeginShard(ctx, shard1ID)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()

	_, err = tx.Exec(ctx, slowExecSQL(1))
	require.Error(t, err)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))

	_ = tx.Rollback(context.Background())
	require.Equal(t, 0, env.client.InFlight())

	// Соединение/пул пригодны для последующих операций.
	require.NoError(t, env.client.Ping(t.Context()))
}

func TestClient_BeginFuncs(t *testing.T) {
	type runner struct {
		name string
		run  func(t *testing.T, env *testEnv, shard pgxsm.ShardID, key testKey, fn func(pgx.Tx) error) error
	}

	runners := []runner{
		{
			name: "Shard_BeginFunc",
			run: func(t *testing.T, env *testEnv, _ pgxsm.ShardID, key testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				s, err := env.client.ResolveKey(key)
				if err != nil {
					return err
				}
				return s.BeginFunc(t.Context(), fn)
			},
		},
		{
			name: "Shard_BeginTxFunc",
			run: func(t *testing.T, env *testEnv, _ pgxsm.ShardID, key testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				s, err := env.client.ResolveKey(key)
				if err != nil {
					return err
				}
				return s.BeginTxFunc(t.Context(), pgx.TxOptions{IsoLevel: pgx.Serializable}, fn)
			},
		},
		{
			name: "Client_BeginShardFunc",
			run: func(t *testing.T, env *testEnv, shard pgxsm.ShardID, _ testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				return env.client.BeginShardFunc(t.Context(), shard, fn)
			},
		},
		{
			name: "Client_BeginTxShardFunc",
			run: func(t *testing.T, env *testEnv, shard pgxsm.ShardID, _ testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				return env.client.BeginTxShardFunc(t.Context(), shard,
					pgx.TxOptions{IsoLevel: pgx.Serializable}, fn)
			},
		},
		{
			name: "Client_BeginPrehasherFunc",
			run: func(t *testing.T, env *testEnv, _ pgxsm.ShardID, key testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				return env.client.BeginPrehasherFunc(t.Context(), key, fn)
			},
		},
		{
			name: "Client_BeginTxPrehasherFunc",
			run: func(t *testing.T, env *testEnv, _ pgxsm.ShardID, key testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				return env.client.BeginTxPrehasherFunc(t.Context(), key,
					pgx.TxOptions{IsoLevel: pgx.Serializable}, fn)
			},
		},
	}

	for _, r := range runners {
		t.Run(r.name, func(t *testing.T) {
			env := newTestEnv(t)

			key := usersForShard(t, "tx-func", shard2ID, 1)[0].ID
			shard := shardForKey(t, key)
			u := testUser{ID: key, Name: "callback", Age: 42}

			t.Run("commits on success", func(t *testing.T) {
				env.reset(t)

				err := r.run(t, env, shard, key, func(tx pgx.Tx) error {
					_, err := tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
					return err
				})
				require.NoError(t, err)
				require.Equal(t, u, env.mustGetUser(t, shard, u.ID))
				require.Equal(t, 0, env.client.InFlight())
			})

			t.Run("rolls back on callback error", func(t *testing.T) {
				env.reset(t)

				err := r.run(t, env, shard, key, func(tx pgx.Tx) error {
					_, err := tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
					require.NoError(t, err)
					return errTestCallback
				})
				require.ErrorIs(t, err, errTestCallback)
				env.assertUserAbsent(t, shard, u.ID)
				require.Equal(t, 0, env.client.InFlight())
			})

			t.Run("rolls back and repanics on panic", func(t *testing.T) {
				env.reset(t)

				require.PanicsWithValue(t, "boom", func() {
					_ = r.run(t, env, shard, key, func(tx pgx.Tx) error {
						_, err := tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
						require.NoError(t, err)
						panic("boom")
					})
				})
				env.assertUserAbsent(t, shard, u.ID)
				require.Equal(t, 0, env.client.InFlight())
			})

			t.Run("rejects nil callback", func(t *testing.T) {
				env.reset(t)

				err := r.run(t, env, shard, key, nil)
				require.ErrorContains(t, err, "func tx is nil")
				require.Equal(t, 0, env.client.InFlight())
			})
		})
	}
}
