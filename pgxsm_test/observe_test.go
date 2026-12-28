//go:build pgxsm_integration

package pgxsm_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

type observerEvent struct {
	info       pgxsm.OperationInfo
	calls      int
	err        error
	startedAt  time.Time
	finishedAt time.Time
}

// recordingObserver потокобезопасно записывает события Observer.
type recordingObserver struct {
	mu     sync.Mutex
	events []observerEvent
}

func (o *recordingObserver) StartOperation(ctx context.Context, info pgxsm.OperationInfo) (context.Context, func(error)) {
	o.mu.Lock()
	idx := len(o.events)
	o.events = append(o.events, observerEvent{info: info, startedAt: time.Now()})
	o.mu.Unlock()

	return ctx, func(err error) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.events[idx].calls++
		if o.events[idx].calls == 1 {
			o.events[idx].err = err
			o.events[idx].finishedAt = time.Now()
		}
	}
}

func (o *recordingObserver) reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = nil
}

func (o *recordingObserver) snapshot() []observerEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]observerEvent(nil), o.events...)
}

func requireFinishedOnce(t *testing.T, events []observerEvent) {
	t.Helper()

	for _, e := range events {
		require.Equal(t, 1, e.calls, "finish must be called once for %+v", e.info)
	}
}

func TestObserver_Operations(t *testing.T) {
	obs := &recordingObserver{}
	env := newTestEnv(t, pgxsm.WithObserver(obs))

	t.Run("shard Exec success", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForShard(t, "obs-exec-ok", shard1ID, 1)[0]
		_, err := env.client.ExecShard(t.Context(), shard1ID, insertUserSQL,
			string(u.ID), u.Name, u.Age)
		require.NoError(t, err)

		events := obs.snapshot()
		require.Len(t, events, 1)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxsm.OperationInfo{
			Operation: pgxsm.OpExec,
			ShardID:   shard1ID,
			ShardName: shard1Name,
			Role:      pgxsm.RoleMaster,
		}, events[0].info)
		require.NoError(t, events[0].err)
	})

	t.Run("shard Exec error", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		_, err := env.client.ExecShard(t.Context(), shard2ID, `THIS IS INVALID SQL`)
		require.Error(t, err)

		events := obs.snapshot()
		require.Len(t, events, 1)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxsm.OperationInfo{
			Operation: pgxsm.OpExec,
			ShardID:   shard2ID,
			ShardName: shard2Name,
			Role:      pgxsm.RoleMaster,
		}, events[0].info)
		require.Error(t, events[0].err)
		require.Equal(t, "42601", pgxsm.SQLState(events[0].err))
	})

	t.Run("shard QueryRow success and no rows", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForShard(t, "obs-query-row", shard1ID, 1)[0]
		env.insert(t, shard1ID, u)

		var (
			rawID string
			got   testUser
		)
		err := env.client.QueryRowShard(t.Context(), shard1ID, selectUserSQL, string(u.ID)).
			Scan(&rawID, &got.Name, &got.Age)
		require.NoError(t, err)

		missing := usersForShard(t, "obs-query-row-missing", shard1ID, 1)[0].ID
		var id string
		err = env.client.QueryRowShard(t.Context(), shard1ID, selectUserSQL, string(missing)).
			Scan(&id)
		require.ErrorIs(t, err, pgx.ErrNoRows)

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)
		for _, e := range events {
			require.Equal(t, pgxsm.OpQueryRow, e.info.Operation)
			require.Equal(t, shard1ID, e.info.ShardID)
			require.Equal(t, shard1Name, e.info.ShardName)
			require.Equal(t, pgxsm.RoleMaster, e.info.Role)
		}
		require.NoError(t, events[0].err)
		require.ErrorIs(t, events[1].err, pgx.ErrNoRows)
	})

	t.Run("shard Query success and error", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForShard(t, "obs-query", shard2ID, 1)[0]
		env.insert(t, shard2ID, u)

		rows, err := env.client.QueryShard(t.Context(), shard2ID, selectAllUsersSQL)
		require.NoError(t, err)
		require.Equal(t, []testUser{u}, scanTestUsers(t, rows))

		errRows, err := env.client.QueryShard(t.Context(), shard2ID,
			`SELECT * FROM missing_table`)
		require.Error(t, err)
		if errRows != nil {
			errRows.Close()
		}

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)
		for _, e := range events {
			require.Equal(t, pgxsm.OpQuery, e.info.Operation)
			require.Equal(t, shard2ID, e.info.ShardID)
			require.Equal(t, shard2Name, e.info.ShardName)
			require.Equal(t, pgxsm.RoleMaster, e.info.Role)
		}
		require.NoError(t, events[0].err)
		require.Error(t, events[1].err)
		require.Equal(t, "42P01", pgxsm.SQLState(events[1].err))
	})

	t.Run("transaction begin exec commit", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForShard(t, "obs-tx-commit", shard1ID, 1)[0]
		tx, err := env.client.BeginShard(t.Context(), shard1ID)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(t.Context()))

		events := obs.snapshot()
		wantOps := []pgxsm.Operation{pgxsm.OpBegin, pgxsm.OpExec, pgxsm.OpCommit}
		require.Len(t, events, len(wantOps))
		requireFinishedOnce(t, events)
		for i, e := range events {
			require.Equal(t, wantOps[i], e.info.Operation)
			require.Equal(t, shard1ID, e.info.ShardID)
			require.Equal(t, shard1Name, e.info.ShardName)
			require.Equal(t, pgxsm.RoleMaster, e.info.Role)
			require.NoError(t, e.err)
		}
	})

	t.Run("transaction rollback", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		tx, err := env.client.BeginShard(t.Context(), shard2ID)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback(t.Context()))

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxsm.OpBegin, events[0].info.Operation)
		require.Equal(t, pgxsm.OpRollback, events[1].info.Operation)
		require.Equal(t, shard2ID, events[1].info.ShardID)
		require.Equal(t, shard2Name, events[1].info.ShardName)
		require.NoError(t, events[0].err)
		require.NoError(t, events[1].err)
	})

	t.Run("BeginTx emits OpBeginTx", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		tx, err := env.client.BeginTxShard(t.Context(), shard1ID,
			pgx.TxOptions{IsoLevel: pgx.Serializable})
		require.NoError(t, err)
		require.NoError(t, tx.Rollback(t.Context()))

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxsm.OpBeginTx, events[0].info.Operation)
		require.Equal(t, pgxsm.OpRollback, events[1].info.Operation)
		require.Equal(t, shard1ID, events[0].info.ShardID)
		require.NoError(t, events[0].err)
	})

	t.Run("shard SendBatch success and error", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForShard(t, "obs-send-batch", shard2ID, 1)[0]
		batch := &pgx.Batch{}
		batch.Queue(insertUserSQL, string(u.ID), u.Name, u.Age)
		br := env.client.SendBatchShard(t.Context(), shard2ID, batch)
		_, err := br.Exec()
		require.NoError(t, err)
		require.NoError(t, br.Close())

		// Повторная вставка того же id в новом батче завершится ошибкой 23505.
		batchDup := &pgx.Batch{}
		batchDup.Queue(insertUserSQL, string(u.ID), u.Name, u.Age)
		brDup := env.client.SendBatchShard(t.Context(), shard2ID, batchDup)
		_, err = brDup.Exec()
		require.Error(t, err)
		_ = brDup.Close()

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)
		for _, e := range events {
			require.Equal(t, pgxsm.OpSendBatch, e.info.Operation)
			require.Equal(t, shard2ID, e.info.ShardID)
			require.Equal(t, shard2Name, e.info.ShardName)
			require.Equal(t, pgxsm.RoleMaster, e.info.Role)
		}
		require.NoError(t, events[0].err)
		require.Equal(t, "23505", pgxsm.SQLState(events[1].err))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("bulk Exec success", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		s1Users := usersForShard(t, "obs-bulk-s1", shard1ID, 2)
		s2Users := usersForShard(t, "obs-bulk-s2", shard2ID, 1)
		users := append(append([]testUser{}, s1Users...), s2Users...)

		result, err := pgxsm.Exec(t.Context(), env.client, users, testUserPrehash, insertUserQuery)
		require.NoError(t, err)
		require.Equal(t, 3, result.Total)

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)

		byShard := make(map[pgxsm.ShardID]observerEvent, len(events))
		for _, e := range events {
			byShard[e.info.ShardID] = e
		}

		e1 := byShard[shard1ID]
		require.Equal(t, pgxsm.OpBatch, e1.info.Operation)
		require.Equal(t, shard1Name, e1.info.ShardName)
		require.Equal(t, pgxsm.RoleMaster, e1.info.Role)
		require.Equal(t, 2, e1.info.BatchSize)
		require.NoError(t, e1.err)

		e2 := byShard[shard2ID]
		require.Equal(t, pgxsm.OpBatch, e2.info.Operation)
		require.Equal(t, shard2Name, e2.info.ShardName)
		require.Equal(t, pgxsm.RoleMaster, e2.info.Role)
		require.Equal(t, 1, e2.info.BatchSize)
		require.NoError(t, e2.err)
	})

	t.Run("bulk Exec error", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		s1 := usersForShard(t, "obs-bulk-err-s1", shard1ID, 1)[0]
		s2 := usersForShard(t, "obs-bulk-err-s2", shard2ID, 1)[0]
		users := []testUser{s1, s2}

		_, err := pgxsm.Exec(t.Context(), env.client, users, testUserPrehash,
			func(u testUser) (string, []any) {
				if u.ID == s2.ID {
					return `THIS IS INVALID SQL`, nil
				}
				return insertUserQuery(u)
			},
		)
		require.Error(t, err)

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)

		byShard := make(map[pgxsm.ShardID]observerEvent, len(events))
		for _, e := range events {
			byShard[e.info.ShardID] = e
		}
		require.NoError(t, byShard[shard1ID].err)
		require.Error(t, byShard[shard2ID].err)
		require.Equal(t, "42601", pgxsm.SQLState(byShard[shard2ID].err))
	})

	t.Run("Ping", func(t *testing.T) {
		obs.reset()

		require.NoError(t, env.client.Ping(t.Context()))

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)

		byShard := make(map[pgxsm.ShardID]observerEvent, len(events))
		for _, e := range events {
			byShard[e.info.ShardID] = e
		}
		for _, shard := range []struct {
			id   pgxsm.ShardID
			name string
		}{
			{id: shard1ID, name: shard1Name},
			{id: shard2ID, name: shard2Name},
		} {
			e := byShard[shard.id]
			require.Equal(t, pgxsm.OpPing, e.info.Operation)
			require.Equal(t, shard.id, e.info.ShardID)
			require.Equal(t, shard.name, e.info.ShardName)
			require.Equal(t, pgxsm.RoleMaster, e.info.Role)
			require.NoError(t, e.err)
		}
	})

	t.Run("role view fills role", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForShard(t, "obs-role", shard1ID, 1)[0]
		env.insert(t, shard1ID, u)

		roleDB, err := env.client.WithRole(pgxsm.RoleAsync)
		require.NoError(t, err)

		var (
			rawID string
			got   testUser
		)
		err = roleDB.QueryRowPrehasher(t.Context(), u.ID, selectUserSQL, string(u.ID)).
			Scan(&rawID, &got.Name, &got.Age)
		require.NoError(t, err)

		events := obs.snapshot()
		require.Len(t, events, 1)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxsm.OpQueryRow, events[0].info.Operation)
		require.Equal(t, shard1ID, events[0].info.ShardID)
		require.Equal(t, shard1Name, events[0].info.ShardName)
		require.Equal(t, pgxsm.RoleAsync, events[0].info.Role)
		require.NoError(t, events[0].err)
	})

	t.Run("slow query finish and duration", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		done := make(chan error, 1)
		go func() {
			_, err := env.client.ExecShard(t.Context(), shard2ID, slowExecSQL(0.25))
			done <- err
		}()

		// Пока запрос выполняется, Observer уже получил start, но ещё не finish.
		require.Eventually(t, func() bool {
			events := obs.snapshot()
			return len(events) == 1 && events[0].calls == 0
		}, 2*time.Second, 5*time.Millisecond)

		require.NoError(t, <-done)

		events := obs.snapshot()
		require.Len(t, events, 1)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxsm.OpExec, events[0].info.Operation)
		require.Equal(t, shard2ID, events[0].info.ShardID)
		require.NoError(t, events[0].err)
		require.GreaterOrEqual(t, events[0].finishedAt.Sub(events[0].startedAt), 200*time.Millisecond)
		require.Equal(t, 0, env.client.InFlight())
	})
}
