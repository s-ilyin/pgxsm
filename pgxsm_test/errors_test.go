//go:build pgxsm_integration

package pgxsm_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func TestErrors_SQLState(t *testing.T) {
	env := newTestEnv(t)

	cases := []struct {
		name      string
		setup     func(t *testing.T) (shard pgxsm.ShardID, sql string, args []any)
		wantState string
	}{
		{
			name: "unique violation",
			setup: func(t *testing.T) (pgxsm.ShardID, string, []any) {
				t.Helper()
				u := usersForShard(t, "err-unique", shard1ID, 1)[0]
				env.insert(t, shard1ID, u)
				return shard1ID, insertUserSQL, []any{string(u.ID), u.Name, u.Age}
			},
			wantState: "23505",
		},
		{
			name: "syntax error",
			setup: func(t *testing.T) (pgxsm.ShardID, string, []any) {
				t.Helper()
				return shard1ID, `THIS IS INVALID SQL SYNTAX`, nil
			},
			wantState: "42601",
		},
		{
			name: "undefined table",
			setup: func(t *testing.T) (pgxsm.ShardID, string, []any) {
				t.Helper()
				return shard2ID, `SELECT * FROM missing_table`, nil
			},
			wantState: "42P01",
		},
		{
			name: "division by zero",
			setup: func(t *testing.T) (pgxsm.ShardID, string, []any) {
				t.Helper()
				return shard2ID, `SELECT 1 / 0`, nil
			},
			wantState: "22012",
		},
		{
			name: "check violation",
			setup: func(t *testing.T) (pgxsm.ShardID, string, []any) {
				t.Helper()
				u := usersForShard(t, "err-check", shard1ID, 1)[0]
				return shard1ID, insertUserSQL, []any{string(u.ID), u.Name, -1}
			},
			wantState: "23514",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env.reset(t)

			shard, query, args := tc.setup(t)
			_, err := env.client.ExecShard(t.Context(), shard, query, args...)
			require.Error(t, err)
			require.Equal(t, tc.wantState, pgxsm.SQLState(err))
			require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
			require.False(t, pgxsm.IsRetryable(err))

			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, tc.wantState, pgErr.Code)
		})
	}

	t.Run("no rows", func(t *testing.T) {
		env.reset(t)

		missing := usersForShard(t, "err-no-rows", shard1ID, 1)[0].ID
		var id string
		err := env.client.QueryRowPrehasher(t.Context(), missing, selectUserSQL, string(missing)).
			Scan(&id)
		require.ErrorIs(t, err, pgx.ErrNoRows)
		require.Empty(t, pgxsm.SQLState(err))
		require.Equal(t, pgxsm.ErrorKindUnknown, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
	})

	t.Run("nil error", func(t *testing.T) {
		require.Equal(t, pgxsm.ErrorKindNone, pgxsm.ClassifyError(nil))
		require.Empty(t, pgxsm.SQLState(nil))
		require.False(t, pgxsm.IsRetryable(nil))
	})
}

func TestErrors_MultiShard(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	users := append(
		usersForShard(t, "err-multi-s1", shard1ID, 1),
		usersForShard(t, "err-multi-s2", shard2ID, 1)...,
	)

	result, err := pgxsm.Exec(t.Context(), env.client, users, testUserPrehash,
		func(_ testUser) (string, []any) {
			return `THIS IS INVALID SQL SYNTAX`, nil
		},
	)
	require.Error(t, err)
	require.NotNil(t, result)
	require.Equal(t, 0, result.Total)
	require.Equal(t, int64(0), result.RowsAffected)

	var multi *pgxsm.MultiShardError
	require.ErrorAs(t, err, &multi)
	require.Len(t, multi.Errs, 2)
	// Ошибки детерминированно отсортированы по ShardID.
	require.Equal(t, shard1ID, multi.Errs[0].ShardID)
	require.Equal(t, shard1Name, multi.Errs[0].ShardName)
	require.Equal(t, shard2ID, multi.Errs[1].ShardID)
	require.Equal(t, shard2Name, multi.Errs[1].ShardName)
	require.Len(t, multi.Shards(), 2)
	require.Len(t, multi.ShardsByName(), 2)
	require.Equal(t, "42601", pgxsm.SQLState(err))

	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "42601", pgErr.Code)

	for _, shardErr := range multi.Errs {
		require.Equal(t, pgxsm.RoleMaster, shardErr.Role)
		require.Equal(t, "42601", pgxsm.SQLState(shardErr))
		require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(shardErr))
		require.ErrorAs(t, shardErr, &pgErr)
	}
	require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
	require.False(t, pgxsm.IsRetryable(err))
	require.Equal(t, 0, env.client.InFlight())

	// Query при ошибке любого шарда возвращает nil и ошибку по всем шардам.
	values, err := pgxsm.Query(t.Context(), env.client, users, testUserPrehash,
		func(_ testUser) (string, []any) {
			return `THIS IS INVALID SQL SYNTAX`, nil
		},
		scanID,
	)
	require.Error(t, err)
	require.Nil(t, values)

	var queryMulti *pgxsm.MultiShardError
	require.ErrorAs(t, err, &queryMulti)
	require.Len(t, queryMulti.Errs, 2)
	require.Equal(t, shard1ID, queryMulti.Errs[0].ShardID)
	require.Equal(t, shard2ID, queryMulti.Errs[1].ShardID)
	require.Equal(t, 0, env.client.InFlight())
}

func TestErrors_Context(t *testing.T) {
	env := newTestEnv(t)

	t.Run("canceled before call", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := env.client.ExecShard(ctx, shard1ID, `SELECT 1`)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, pgxsm.ErrorKindCanceled, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
	})

	t.Run("deadline exceeded during slow query", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		_, err := env.client.ExecShard(ctx, shard1ID, slowExecSQL(1))
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("deadline exceeded during QueryRow slow scan", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		var one int
		err := env.client.QueryRowShard(ctx, shard2ID, slowSQL(1)).Scan(&one)
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("deadline exceeded during SendBatch", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		batch := &pgx.Batch{}
		batch.Queue(slowExecSQL(1))
		br := env.client.SendBatchShard(ctx, shard1ID, batch)
		_, err := br.Exec()
		require.Error(t, err)
		_ = br.Close()
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.Equal(t, 0, env.client.InFlight())
	})
}

func TestErrors_LockTimeoutRetryable(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	u := usersForShard(t, "err-lock-timeout", shard1ID, 1)[0]
	env.insert(t, shard1ID, u)

	tx1, err := env.client.BeginShard(t.Context(), shard1ID)
	require.NoError(t, err)
	defer func() { _ = tx1.Rollback(context.Background()) }()

	_, err = tx1.Exec(t.Context(), `UPDATE users SET age = age + 1 WHERE id = $1`, string(u.ID))
	require.NoError(t, err)

	tx2, err := env.client.BeginShard(t.Context(), shard1ID)
	require.NoError(t, err)
	defer func() { _ = tx2.Rollback(context.Background()) }()

	_, err = tx2.Exec(t.Context(), `SET LOCAL lock_timeout = '50ms'`)
	require.NoError(t, err)

	_, err = tx2.Exec(t.Context(), `UPDATE users SET age = age + 1 WHERE id = $1`, string(u.ID))
	require.Error(t, err)
	require.Equal(t, "55P03", pgxsm.SQLState(err))
	require.Equal(t, pgxsm.ErrorKindRetryable, pgxsm.ClassifyError(err))
	require.True(t, pgxsm.IsRetryable(err))

	require.NoError(t, tx2.Rollback(t.Context()))
	require.NoError(t, tx1.Commit(t.Context()))
	require.Equal(t, 0, env.client.InFlight())

	got := env.mustGetUser(t, shard1ID, u.ID)
	require.Equal(t, u.Age+1, got.Age)
}

func TestErrors_SerializationFailureRetryable(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	u := usersForShard(t, "err-serialization", shard1ID, 1)[0]
	env.insert(t, shard1ID, u)

	tx1, err := env.client.BeginTxShard(t.Context(), shard1ID,
		pgx.TxOptions{IsoLevel: pgx.Serializable})
	require.NoError(t, err)
	defer func() { _ = tx1.Rollback(context.Background()) }()

	_, err = tx1.Exec(t.Context(), `UPDATE users SET age = age + 1 WHERE id = $1`, string(u.ID))
	require.NoError(t, err)

	tx2Done := make(chan error, 1)
	go func() {
		tx2, beginErr := env.client.BeginTxShard(t.Context(), shard1ID,
			pgx.TxOptions{IsoLevel: pgx.Serializable})
		if beginErr != nil {
			tx2Done <- beginErr
			return
		}
		_, execErr := tx2.Exec(t.Context(),
			`UPDATE users SET age = age + 1 WHERE id = $1`, string(u.ID))
		_ = tx2.Rollback(context.Background())
		tx2Done <- execErr
	}()

	// Ждём, пока вторая транзакция встанет в ожидание блокировки строки:
	// только тогда её снимок гарантированно старше коммита tx1.
	require.Eventually(t, func() bool {
		var waiting int
		err := env.poolFor(t, shard1ID).QueryRow(t.Context(), `
			SELECT COUNT(*)
			FROM pg_stat_activity
			WHERE datname = current_database()
			  AND pid <> pg_backend_pid()
			  AND wait_event_type = 'Lock'
			  AND query LIKE 'UPDATE users SET age = age + 1%'
		`).Scan(&waiting)
		return err == nil && waiting > 0
	}, 3*time.Second, 10*time.Millisecond)

	require.NoError(t, tx1.Commit(t.Context()))

	var execErr error
	select {
	case execErr = <-tx2Done:
	case <-time.After(5 * time.Second):
		t.Fatal("second serializable transaction did not finish")
	}

	require.Error(t, execErr)
	require.Equal(t, "40001", pgxsm.SQLState(execErr))
	require.Equal(t, pgxsm.ErrorKindRetryable, pgxsm.ClassifyError(execErr))
	require.True(t, pgxsm.IsRetryable(execErr))
	require.Equal(t, 0, env.client.InFlight())

	// Применилась только первая транзакция.
	got := env.mustGetUser(t, shard1ID, u.ID)
	require.Equal(t, u.Age+1, got.Age)
}
