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

func TestClient_Shutdown(t *testing.T) {
	t.Run("drains in-flight operation and rejects new ones", func(t *testing.T) {
		env := newTestEnv(t)

		opDone := make(chan error, 1)
		go func() {
			_, err := env.client.ExecShard(context.Background(), shard1ID, slowExecSQL(0.5))
			opDone <- err
		}()
		require.Eventually(t, func() bool {
			return env.client.InFlight() == 1
		}, 2*time.Second, 5*time.Millisecond)

		shutdownDone := make(chan error, 1)
		go func() {
			shutdownDone <- env.client.Shutdown(context.Background())
		}()
		require.Eventually(t, func() bool {
			return env.client.State() == pgxsm.StateDraining
		}, 2*time.Second, 5*time.Millisecond)

		// Новые операции во время draining отклоняются без отправки в БД.
		_, err := env.client.ExecShard(t.Context(), shard1ID, `SELECT 1`)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
		_, err = env.client.ResolveID(shard1ID)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
		require.ErrorIs(t, env.client.Ping(t.Context()), pgxsm.ErrClientClosed)

		// Уже начатая операция завершается успешно, Shutdown ждёт её.
		require.NoError(t, <-opDone)
		require.NoError(t, <-shutdownDone)
		require.Equal(t, pgxsm.StateClosed, env.client.State())
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("timeout while draining", func(t *testing.T) {
		env := newTestEnv(t)

		opDone := make(chan error, 1)
		go func() {
			_, err := env.client.ExecShard(context.Background(), shard1ID, slowExecSQL(1.0))
			opDone <- err
		}()
		require.Eventually(t, func() bool {
			return env.client.InFlight() == 1
		}, 2*time.Second, 5*time.Millisecond)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		err := env.client.Shutdown(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.StateDraining, env.client.State())

		// Закрытие пулов продолжается в фоне и завершается после in-flight операции.
		require.NoError(t, <-opDone)
		require.Eventually(t, func() bool {
			return env.client.State() == pgxsm.StateClosed
		}, 3*time.Second, 10*time.Millisecond)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("canceled context starts close", func(t *testing.T) {
		env := newTestEnv(t)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := env.client.Shutdown(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.Eventually(t, func() bool {
			return env.client.State() == pgxsm.StateClosed
		}, 2*time.Second, 5*time.Millisecond)

		_, err = env.client.ExecShard(t.Context(), shard1ID, `SELECT 1`)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
	})

	t.Run("idempotent and concurrent", func(t *testing.T) {
		env := newTestEnv(t)

		const goroutines = 5
		errs := make(chan error, goroutines)
		for range goroutines {
			go func() {
				errs <- env.client.Shutdown(context.Background())
			}()
		}
		for range goroutines {
			require.NoError(t, <-errs)
		}

		require.Equal(t, pgxsm.StateClosed, env.client.State())
		require.NoError(t, env.client.Shutdown(context.Background()))
		require.Empty(t, env.client.Stats())
	})

	t.Run("rejects operations after shutdown", func(t *testing.T) {
		env := newTestEnv(t)
		require.Equal(t, pgxsm.StateOpen, env.client.State())
		require.Equal(t, 0, env.client.InFlight())

		require.NoError(t, env.client.Shutdown(t.Context()))
		require.Equal(t, pgxsm.StateClosed, env.client.State())

		ctx := t.Context()

		_, err := env.client.ExecShard(ctx, shard1ID, `SELECT 1`)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
		require.Equal(t, pgxsm.ErrorKindCanceled, pgxsm.ClassifyError(err))

		rows, err := env.client.QueryShard(ctx, shard1ID, selectAllUsersSQL)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
		require.Nil(t, rows)
		if rows != nil {
			rows.Close()
		}

		var id string
		err = env.client.QueryRowShard(ctx, shard1ID, selectUserSQL, "missing").Scan(&id)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)

		_, err = env.client.ResolveKey(testKey("after-shutdown"))
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)

		_, err = env.client.BeginShard(ctx, shard1ID)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)

		_, err = env.client.BeginPrehasher(ctx, testKey("after-shutdown"))
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)

		br := env.client.SendBatchShard(ctx, shard1ID, &pgx.Batch{})
		require.ErrorIs(t, br.Close(), pgxsm.ErrClientClosed)

		_, err = pgxsm.Exec(ctx, env.client, []testUser{{ID: testKey("after-shutdown")}},
			testUserPrehash, insertUserQuery)
		require.Error(t, err)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
		require.Equal(t, pgxsm.ErrorKindCanceled, pgxsm.ClassifyError(err))

		_, err = pgxsm.Query(ctx, env.client, []testUser{{ID: testKey("after-shutdown")}},
			testUserPrehash, selectUserNameQuery, scanName)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)

		_, err = pgxsm.ForEachRow(ctx, env.client, scanID, selectAllUsersSQL)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)

		require.ErrorIs(t, env.client.Ping(ctx), pgxsm.ErrClientClosed)
		require.Empty(t, env.client.Stats())
		require.NoError(t, env.client.Shutdown(ctx))
	})

	t.Run("shutdown via role view closes base", func(t *testing.T) {
		env := newTestEnv(t)

		view, err := env.client.WithRole(pgxsm.RoleAsync)
		require.NoError(t, err)

		require.NoError(t, view.Shutdown(t.Context()))
		require.Equal(t, pgxsm.StateClosed, env.client.State())
		require.Equal(t, pgxsm.StateClosed, view.State())

		_, err = env.client.ExecShard(t.Context(), shard1ID, `SELECT 1`)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
		_, err = view.ExecShard(t.Context(), shard1ID, `SELECT 1`)
		require.ErrorIs(t, err, pgxsm.ErrClientClosed)
	})

	t.Run("open rows hold lease until close", func(t *testing.T) {
		env := newTestEnv(t)
		env.reset(t)

		u := usersForShard(t, "lifecycle-rows", shard1ID, 1)[0]
		env.insert(t, shard1ID, u)

		rows, err := env.client.QueryShard(t.Context(), shard1ID, selectAllUsersSQL)
		require.NoError(t, err)
		require.Equal(t, 1, env.client.InFlight())

		shutdownDone := make(chan error, 1)
		go func() {
			shutdownDone <- env.client.Shutdown(context.Background())
		}()
		require.Eventually(t, func() bool {
			return env.client.State() == pgxsm.StateDraining
		}, 2*time.Second, 5*time.Millisecond)

		select {
		case err := <-shutdownDone:
			t.Fatalf("Shutdown completed with open rows: %v", err)
		default:
		}

		rows.Close()
		require.NoError(t, <-shutdownDone)
		require.Equal(t, pgxsm.StateClosed, env.client.State())
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("QueryRow holds lease until scan", func(t *testing.T) {
		env := newTestEnv(t)

		row := env.client.QueryRowShard(t.Context(), shard1ID, `SELECT 42`)
		require.Equal(t, 1, env.client.InFlight())

		shutdownDone := make(chan error, 1)
		go func() {
			shutdownDone <- env.client.Shutdown(context.Background())
		}()
		require.Eventually(t, func() bool {
			return env.client.State() == pgxsm.StateDraining
		}, 2*time.Second, 5*time.Millisecond)

		var got int
		require.NoError(t, row.Scan(&got))
		require.Equal(t, 42, got)
		require.NoError(t, <-shutdownDone)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("SendBatch holds lease until close", func(t *testing.T) {
		env := newTestEnv(t)

		batch := &pgx.Batch{}
		batch.Queue(`SELECT 7`)
		br := env.client.SendBatchShard(t.Context(), shard2ID, batch)
		require.Equal(t, 1, env.client.InFlight())

		shutdownDone := make(chan error, 1)
		go func() {
			shutdownDone <- env.client.Shutdown(context.Background())
		}()
		require.Eventually(t, func() bool {
			return env.client.State() == pgxsm.StateDraining
		}, 2*time.Second, 5*time.Millisecond)

		tag, err := br.Exec()
		require.NoError(t, err)
		require.Equal(t, "SELECT 1", tag.String())
		require.NoError(t, br.Close())
		require.NoError(t, <-shutdownDone)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("transaction holds lease until commit", func(t *testing.T) {
		env := newTestEnv(t)
		env.reset(t)

		u := usersForShard(t, "lifecycle-tx", shard1ID, 1)[0]
		tx, err := env.client.BeginShard(t.Context(), shard1ID)
		require.NoError(t, err)
		require.Equal(t, 1, env.client.InFlight())

		shutdownDone := make(chan error, 1)
		go func() {
			shutdownDone <- env.client.Shutdown(context.Background())
		}()
		require.Eventually(t, func() bool {
			return env.client.State() == pgxsm.StateDraining
		}, 2*time.Second, 5*time.Millisecond)

		_, err = tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(t.Context()))
		require.NoError(t, <-shutdownDone)
		require.Equal(t, 0, env.client.InFlight())
		require.Equal(t, u, env.mustGetUser(t, shard1ID, u.ID))
	})

	t.Run("slow bulk operation drains", func(t *testing.T) {
		env := newTestEnv(t)

		bulkDone := make(chan error, 1)
		go func() {
			_, err := pgxsm.ForEachRow(context.Background(), env.client, scanID, slowSQL(0.5))
			bulkDone <- err
		}()
		require.Eventually(t, func() bool {
			return env.client.InFlight() > 0
		}, 2*time.Second, 5*time.Millisecond)

		shutdownDone := make(chan error, 1)
		go func() {
			shutdownDone <- env.client.Shutdown(context.Background())
		}()
		require.Eventually(t, func() bool {
			return env.client.State() == pgxsm.StateDraining
		}, 2*time.Second, 5*time.Millisecond)

		require.NoError(t, <-bulkDone)
		require.NoError(t, <-shutdownDone)
		require.Equal(t, pgxsm.StateClosed, env.client.State())
		require.Equal(t, 0, env.client.InFlight())
	})
}
