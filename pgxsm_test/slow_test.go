//go:build pgxsm_integration

package pgxsm_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func TestConcurrencyLimit(t *testing.T) {
	t.Run("concurrency 1 processes shards sequentially", func(t *testing.T) {
		env := newTestEnv(t, pgxsm.WithConcurrency(1))
		env.reset(t)

		started := time.Now()
		ids, err := pgxsm.ForEachRow(t.Context(), env.client, scanID, slowSQL(0.2))
		elapsed := time.Since(started)
		require.NoError(t, err)
		require.Len(t, ids, 2)
		// Два шарда по 0.2с не могут выполняться параллельно.
		require.GreaterOrEqual(t, elapsed, 330*time.Millisecond)
	})

	t.Run("concurrency 2 processes shards in parallel", func(t *testing.T) {
		env := newTestEnv(t, pgxsm.WithConcurrency(2))
		env.reset(t)

		started := time.Now()
		ids, err := pgxsm.ForEachRow(t.Context(), env.client, scanID, slowSQL(0.2))
		elapsed := time.Since(started)
		require.NoError(t, err)
		require.Len(t, ids, 2)
		require.Less(t, elapsed, 330*time.Millisecond)
	})
}

func TestRunBatch_Direct(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		env := newTestEnv(t)
		env.reset(t)

		users := usersForShard(t, "runbatch-success", shard1ID, 2)
		var tags []pgconn.CommandTag

		err := env.client.RunBatch(t.Context(), shard1ID,
			func(batch *pgx.Batch) {
				for _, u := range users {
					batch.Queue(insertUserSQL, string(u.ID), u.Name, u.Age)
				}
			},
			func(br pgx.BatchResults, batchLen int) error {
				require.Equal(t, 2, batchLen)
				for range batchLen {
					tag, err := br.Exec()
					if err != nil {
						return err
					}
					tags = append(tags, tag)
				}
				return nil
			},
		)
		require.NoError(t, err)
		require.Len(t, tags, 2)
		for _, tag := range tags {
			require.Equal(t, int64(1), tag.RowsAffected())
		}
		for _, u := range users {
			require.Equal(t, u, env.mustGetUser(t, shard1ID, u.ID))
		}
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("consume error rolls back batch transaction", func(t *testing.T) {
		env := newTestEnv(t)
		env.reset(t)

		u := usersForShard(t, "runbatch-rollback", shard1ID, 1)[0]
		err := env.client.RunBatch(t.Context(), shard1ID,
			func(batch *pgx.Batch) {
				batch.Queue(insertUserSQL, string(u.ID), u.Name, u.Age)
			},
			func(br pgx.BatchResults, batchLen int) error {
				require.Equal(t, 1, batchLen)
				_, execErr := br.Exec()
				require.NoError(t, execErr)
				return errTestCallback
			},
		)
		require.ErrorIs(t, err, errTestCallback)
		env.assertUserAbsent(t, shard1ID, u.ID)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("invalid arguments", func(t *testing.T) {
		env := newTestEnv(t)

		err := env.client.RunBatch(t.Context(), shard1ID, nil,
			func(pgx.BatchResults, int) error { return nil })
		require.ErrorContains(t, err, "build func is nil")

		err = env.client.RunBatch(t.Context(), shard1ID,
			func(*pgx.Batch) {}, nil)
		require.ErrorContains(t, err, "consume func is nil")

		err = env.client.RunBatch(t.Context(), 99,
			func(*pgx.Batch) {}, func(pgx.BatchResults, int) error { return nil })
		require.ErrorContains(t, err, "not found")
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("canceled context", func(t *testing.T) {
		env := newTestEnv(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := env.client.RunBatch(ctx, shard1ID,
			func(*pgx.Batch) {}, func(pgx.BatchResults, int) error { return nil })
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("slow batch deadline exceeded", func(t *testing.T) {
		env := newTestEnv(t)

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		err := env.client.RunBatch(ctx, shard1ID,
			func(batch *pgx.Batch) {
				batch.Queue(slowExecSQL(1))
			},
			func(br pgx.BatchResults, batchLen int) error {
				require.Equal(t, 1, batchLen)
				_, err := br.Exec()
				return err
			},
		)
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("unknown shard in consume error", func(t *testing.T) {
		env := newTestEnv(t)

		err := env.client.RunBatch(t.Context(), shard2ID,
			func(batch *pgx.Batch) {
				batch.Queue(`SELECT 1`)
			},
			func(br pgx.BatchResults, batchLen int) error {
				require.Equal(t, 1, batchLen)
				rows, err := br.Query()
				if err != nil {
					return err
				}
				rows.Close()
				return rows.Err()
			},
		)
		require.NoError(t, err)
		require.Equal(t, 0, env.client.InFlight())
	})
}

const (
	stressWorkers    = 16
	stressIterations = 4
)

func stressWorker(ctx context.Context, env *testEnv, worker int, errs chan<- error, inserted *atomic.Int64) {
	for iter := range stressIterations {
		if err := stressIteration(ctx, env, worker, iter); err != nil {
			errs <- err
			return
		}
		inserted.Add(2)
	}
}

func stressIteration(ctx context.Context, env *testEnv, worker, iter int) error {
	u := testUser{
		ID:   testKey(fmt.Sprintf("stress-%d-%d", worker, iter)),
		Name: fmt.Sprintf("stress-name-%d-%d", worker, iter),
		Age:  worker + iter,
	}

	if _, err := env.client.ExecPrehasher(ctx, u.ID, insertUserSQL,
		string(u.ID), u.Name, u.Age); err != nil {
		return fmt.Errorf("insert %s: %w", u.ID, err)
	}

	// Транзакция обновляет возраст и вставляет вторую строку.
	extra := testUser{
		ID:   testKey(fmt.Sprintf("stress-%d-%d-extra", worker, iter)),
		Name: "extra-" + u.Name,
		Age:  1,
	}
	err := env.client.BeginPrehasherFunc(ctx, u.ID, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`UPDATE users SET age = age + 1 WHERE id = $1`, string(u.ID)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, insertUserSQL, string(extra.ID), extra.Name, extra.Age)
		return err
	})
	if err != nil {
		return fmt.Errorf("tx %s: %w", u.ID, err)
	}

	// Чтение через role-bound представление.
	roleDB, err := env.client.WithRole(pgxsm.RoleSync)
	if err != nil {
		return fmt.Errorf("with role: %w", err)
	}
	var age int
	if err := roleDB.QueryRowPrehasher(ctx, u.ID,
		`SELECT age FROM users WHERE id = $1`, string(u.ID)).Scan(&age); err != nil {
		return fmt.Errorf("select %s: %w", u.ID, err)
	}
	if age != u.Age+1 {
		return fmt.Errorf("age %s = %d, want %d", u.ID, age, u.Age+1)
	}
	return nil
}

func stressSlowQueries(ctx context.Context, env *testEnv, errs chan<- error) {
	for range 4 {
		if _, err := env.client.ExecShard(ctx, shard1ID, slowExecSQL(0.05)); err != nil {
			errs <- fmt.Errorf("slow shard-1: %w", err)
			return
		}
		if _, err := env.client.ExecShard(ctx, shard2ID, slowExecSQL(0.05)); err != nil {
			errs <- fmt.Errorf("slow shard-2: %w", err)
			return
		}
	}
}

func stressBadQueries(ctx context.Context, env *testEnv, errs chan<- error) {
	for range 4 {
		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			_, err := env.client.ExecShard(ctx, shard, `THIS IS INVALID SQL`)
			if err == nil || pgxsm.SQLState(err) != "42601" {
				errs <- fmt.Errorf("expected syntax error on shard %d, got %w", shard, err)
				return
			}
		}
	}
}

func TestConcurrentStress(t *testing.T) {
	env := newTestEnv(t, pgxsm.WithConcurrency(4))
	env.reset(t)

	var (
		wg       sync.WaitGroup
		errs     = make(chan error, stressWorkers*stressIterations+2)
		inserted atomic.Int64
	)

	for worker := range stressWorkers {
		wg.Go(func() {
			stressWorker(t.Context(), env, worker, errs, &inserted)
		})
	}

	// Параллельно с полезной нагрузкой идут долгие запросы и запросы с ошибками.
	wg.Go(func() { stressSlowQueries(t.Context(), env, errs) })
	wg.Go(func() { stressBadQueries(t.Context(), env, errs) })

	wg.Wait()
	close(errs)

	var allErrs []error
	for err := range errs {
		allErrs = append(allErrs, err)
	}
	require.NoError(t, errors.Join(allErrs...))

	require.Equal(t, int(inserted.Load()), env.totalUsers(t))
	require.Equal(t, int64(stressWorkers*stressIterations*2), inserted.Load())
	require.Equal(t, 0, env.client.InFlight())

	// После смешанной нагрузки клиент и все роли остаются работоспособны.
	require.NoError(t, env.client.Ping(t.Context()))
	for _, role := range []pgxsm.ClusterRole{pgxsm.RoleMaster, pgxsm.RoleSync, pgxsm.RoleAsync} {
		require.NoError(t, env.client.PingRole(t.Context(), role))
	}
}

func TestSlowQueryCancellationReleasesResources(t *testing.T) {
	env := newTestEnv(t, pgxsm.WithPoolOptions(pgxsm.WithPoolMaxConns(8)))
	env.reset(t)

	t.Run("single canceled query", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		_, err := env.client.ExecShard(ctx, shard1ID, slowExecSQL(1))
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("many concurrent canceled slow queries", func(t *testing.T) {
		const goroutines = 12
		var wg sync.WaitGroup
		errCh := make(chan error, goroutines)

		for i := range goroutines {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()

				shard := shard1ID
				if i%2 == 1 {
					shard = shard2ID
				}
				_, err := env.client.ExecShard(ctx, shard, slowExecSQL(1))
				if err == nil {
					errCh <- fmt.Errorf("query %d unexpectedly succeeded", i)
					return
				}
				if !errors.Is(err, context.DeadlineExceeded) {
					errCh <- fmt.Errorf("query %d error = %w, want deadline exceeded", i, err)
				}
			}(i)
		}

		wg.Wait()
		close(errCh)
		var errs []error
		for err := range errCh {
			errs = append(errs, err)
		}
		require.NoError(t, errors.Join(errs...))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("pool remains usable after cancellations", func(t *testing.T) {
		for i := range 10 {
			shard := shard1ID
			if i%2 == 1 {
				shard = shard2ID
			}
			var one int
			err := env.client.QueryRowShard(t.Context(), shard, `SELECT 1`).Scan(&one)
			require.NoError(t, err)
			require.Equal(t, 1, one)
		}
		require.NoError(t, env.client.Ping(t.Context()))
		require.Equal(t, 0, env.client.InFlight())

		for _, role := range []pgxsm.ClusterRole{pgxsm.RoleMaster, pgxsm.RoleSync, pgxsm.RoleAsync} {
			stats := env.client.StatsForRole(role)
			require.Len(t, stats, 2)
			for shard := range stats {
				require.Eventually(t, func() bool {
					return env.client.StatsForRole(role)[shard].AcquiredConns() == 0
				}, 2*time.Second, 5*time.Millisecond)
			}
		}
	})
}

func TestConcurrentSlowQueriesAndShutdown(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	const workers = 6
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for i := range workers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			shard := shard1ID
			if i%2 == 1 {
				shard = shard2ID
			}
			_, err := env.client.ExecShard(context.Background(), shard, slowExecSQL(0.5))
			if err != nil {
				errCh <- fmt.Errorf("worker %d: %w", i, err)
			}
		}(i)
	}

	require.Eventually(t, func() bool {
		return env.client.InFlight() >= workers
	}, 2*time.Second, 5*time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, env.client.Shutdown(shutdownCtx))
	require.Equal(t, pgxsm.StateClosed, env.client.State())

	wg.Wait()
	close(errCh)
	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}
	require.NoError(t, errors.Join(errs...))
	require.Equal(t, 0, env.client.InFlight())

	_, err := env.client.ExecShard(t.Context(), shard1ID, `SELECT 1`)
	require.ErrorIs(t, err, pgxsm.ErrClientClosed)
}
