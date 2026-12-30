package pgxsm_test

import (
	"context"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/s-ilyin/pgxsm/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type observedEvent struct {
	info     pgxsm.OperationInfo
	err      error
	finishes int
}

type testObserver struct {
	mu      sync.Mutex
	events  []*observedEvent
	onStart func(context.Context, pgxsm.OperationInfo) context.Context
}

func (o *testObserver) StartOperation(ctx context.Context, info pgxsm.OperationInfo) (context.Context, func(error)) {
	ev := &observedEvent{info: info}
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()

	if o.onStart != nil {
		ctx = o.onStart(ctx, info)
	}

	return ctx, func(err error) {
		o.mu.Lock()
		defer o.mu.Unlock()
		ev.err = err
		ev.finishes++
	}
}

func (o *testObserver) snapshot() []observedEvent {
	o.mu.Lock()
	defer o.mu.Unlock()

	res := make([]observedEvent, len(o.events))
	for i, ev := range o.events {
		res[i] = *ev
	}
	return res
}

func (o *testObserver) reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = nil
}

func resolveShard(t *testing.T, cm *clientMock, id pgxsm.ShardID) *pgxsm.Shard {
	t.Helper()

	cm.wrapPoolMock.EXPECT().GetPool(id, pgxsm.RoleMaster).Return(cm.poolMock, nil).Once()

	s, err := cm.ResolveID(id)
	require.NoError(t, err)
	return s
}

func newObservedWrapTx(t *testing.T, cm *clientMock, o *testObserver) pgx.Tx {
	t.Helper()

	pgxsm.WithObserver(o)(cm.Client)
	s := resolveShard(t, cm, 0)
	cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()

	tx, err := s.Begin(t.Context())
	require.NoError(t, err)
	o.reset()
	return tx
}

type observeCtxKey struct{}

func TestObserver_ShardOperations(t *testing.T) {
	t.Parallel()

	t.Run("Exec success emits operation info and finishes once", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)

		s := resolveShard(t, cm, 1)
		cm.poolMock.EXPECT().
			Exec(mock.Anything, `INSERT INTO users (name) VALUES ($1)`, mock.Anything).
			Return(pgconn.NewCommandTag("INSERT 1"), nil).
			Once()

		tag, err := s.Exec(t.Context(), `INSERT INTO users (name) VALUES ($1)`, "Alice")
		require.NoError(t, err)
		require.Equal(t, "INSERT 1", tag.String())

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxsm.OperationInfo{
			Operation: pgxsm.OpExec,
			ShardID:   1,
			ShardName: "shard-2",
			Role:      pgxsm.RoleMaster,
		}, events[0].info)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("Exec error is passed to finish", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)

		s := resolveShard(t, cm, 0)
		cm.poolMock.EXPECT().
			Exec(mock.Anything, mock.Anything, mock.Anything).
			Return(pgconn.CommandTag{}, assert.AnError).
			Once()

		_, err := s.Exec(t.Context(), `DELETE FROM users WHERE id = $1`, 1)
		require.ErrorIs(t, err, assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("Query success and error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		s := resolveShard(t, cm, 2)

		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Close().Return().Once()
		cm.poolMock.EXPECT().
			Query(mock.Anything, `SELECT * FROM users WHERE id = $1`, mock.Anything).
			Return(rows, nil).
			Once()

		got, err := s.Query(t.Context(), `SELECT * FROM users WHERE id = $1`, 1)
		require.NoError(t, err)
		require.NotSame(t, rows, got)
		require.NotNil(t, got)
		got.Close()

		cm.poolMock.EXPECT().
			Query(mock.Anything, `SELECT * FROM users WHERE id = $1`, mock.Anything).
			Return(nil, assert.AnError).
			Once()

		errRows, err := s.Query(t.Context(), `SELECT * FROM users WHERE id = $1`, 1)
		require.ErrorIs(t, err, assert.AnError)
		require.Nil(t, errRows)
		if errRows != nil {
			errRows.Close()
		}

		events := o.snapshot()
		require.Len(t, events, 2)
		require.Equal(t, pgxsm.OpQuery, events[0].info.Operation)
		require.Equal(t, pgxsm.ShardID(2), events[0].info.ShardID)
		require.Equal(t, "shard-3", events[0].info.ShardName)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
		require.ErrorIs(t, events[1].err, assert.AnError)
		require.Equal(t, 1, events[1].finishes)
	})

	t.Run("QueryRow finishes on Scan", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		s := resolveShard(t, cm, 3)

		cm.poolMock.EXPECT().
			QueryRow(mock.Anything, `SELECT name FROM users`).
			Return(cm.pgxRowMock).
			Once()
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(assert.AnError).Times(2)

		row := s.QueryRow(t.Context(), `SELECT name FROM users`)
		require.NotNil(t, row)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxsm.OpQueryRow, events[0].info.Operation)
		require.Equal(t, pgxsm.ShardID(3), events[0].info.ShardID)
		require.Equal(t, 0, events[0].finishes)

		var name string
		err := row.Scan(&name)
		require.ErrorIs(t, err, assert.AnError)
		err = row.Scan(&name)
		require.ErrorIs(t, err, assert.AnError)

		events = o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("QueryRow nil row finishes immediately", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		s := resolveShard(t, cm, 0)

		cm.poolMock.EXPECT().
			QueryRow(mock.Anything, `SELECT name FROM users`).
			Return(nil).
			Once()

		row := s.QueryRow(t.Context(), `SELECT name FROM users`)
		require.Nil(t, row)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch finishes on Close and records Exec error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		s := resolveShard(t, cm, 1)

		br := mocks.NewPgxBatchResultsMock(t)
		cm.poolMock.EXPECT().
			SendBatch(mock.Anything, mock.MatchedBy(func(batch *pgx.Batch) bool {
				return batch.Len() == 1 && batch.QueuedQueries[0].SQL == `DELETE FROM users`
			})).
			Return(br).
			Once()
		br.EXPECT().Exec().Return(pgconn.CommandTag{}, assert.AnError).Once()
		br.EXPECT().Close().Return(nil).Once()

		batch := &pgx.Batch{}
		batch.Queue(`DELETE FROM users`)
		got := s.SendBatch(t.Context(), batch)
		require.NotNil(t, got)
		require.NotSame(t, br, got)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxsm.OpSendBatch, events[0].info.Operation)
		require.Equal(t, 0, events[0].finishes)

		_, err := got.Exec()
		require.ErrorIs(t, err, assert.AnError)
		events = o.snapshot()
		require.Equal(t, 0, events[0].finishes)

		require.NoError(t, got.Close())
		events = o.snapshot()
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch records Query and QueryRow errors until Close", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		s := resolveShard(t, cm, 0)

		br := mocks.NewPgxBatchResultsMock(t)
		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Close().Return().Once()
		cm.poolMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(br).Once()
		br.EXPECT().Query().Return(rows, nil).Once()
		br.EXPECT().QueryRow().Return(cm.pgxRowMock).Once()
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(assert.AnError).Once()
		br.EXPECT().Close().Return(nil).Once()

		batch := &pgx.Batch{}
		batch.Queue(`SELECT 1`)
		got := s.SendBatch(t.Context(), batch)

		gotRows, err := got.Query()
		require.NoError(t, err)
		require.Same(t, rows, gotRows)
		gotRows.Close()

		row := got.QueryRow()
		require.NotNil(t, row)
		var id string
		require.ErrorIs(t, row.Scan(&id), assert.AnError)

		require.NoError(t, got.Close())
		events := o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch nil batch emits error and does not call pool", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		s := resolveShard(t, cm, 0)

		got := s.SendBatch(t.Context(), nil)
		require.ErrorContains(t, got.Close(), "batch is nil")

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxsm.OpSendBatch, events[0].info.Operation)
		require.Error(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("Begin and BeginTx emit operations", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		s := resolveShard(t, cm, 0)

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		tx, err := s.Begin(t.Context())
		require.NoError(t, err)
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil).Once()
		require.NoError(t, tx.Rollback(t.Context()))

		opts := pgx.TxOptions{IsoLevel: pgx.Serializable}
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil).Once()
		tx, err = s.BeginTx(t.Context(), opts)
		require.NoError(t, err)
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil).Once()
		require.NoError(t, tx.Commit(t.Context()))

		events := o.snapshot()
		require.Len(t, events, 4)
		require.Equal(t, pgxsm.OpBegin, events[0].info.Operation)
		require.Equal(t, pgxsm.OpRollback, events[1].info.Operation)
		require.Equal(t, pgxsm.OpBeginTx, events[2].info.Operation)
		require.Equal(t, pgxsm.OpCommit, events[3].info.Operation)
		for _, ev := range events {
			require.Equal(t, pgxsm.ShardID(0), ev.info.ShardID)
			require.Equal(t, "shard-1", ev.info.ShardName)
			require.Equal(t, pgxsm.RoleMaster, ev.info.Role)
			require.Equal(t, 1, ev.finishes)
		}
	})

	t.Run("observer context is passed to pool", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{
			onStart: func(ctx context.Context, _ pgxsm.OperationInfo) context.Context {
				return context.WithValue(ctx, observeCtxKey{}, "observed")
			},
		}
		pgxsm.WithObserver(o)(cm.Client)
		s := resolveShard(t, cm, 0)

		cm.poolMock.EXPECT().
			Exec(mock.MatchedBy(func(ctx context.Context) bool {
				return ctx.Value(observeCtxKey{}) == "observed"
			}), `SELECT 1`).
			Return(pgconn.NewCommandTag("SELECT 1"), nil).
			Once()

		_, err := s.Exec(t.Context(), `SELECT 1`)
		require.NoError(t, err)
	})

	t.Run("ObserverFunc adapter and nil returned values are supported", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		observer := pgxsm.ObserverFunc(func(ctx context.Context, info pgxsm.OperationInfo) (context.Context, func(error)) {
			require.Equal(t, pgxsm.OpExec, info.Operation)
			return nil, nil
		})
		pgxsm.WithObserver(observer)(cm.Client)
		s := resolveShard(t, cm, 0)

		cm.poolMock.EXPECT().
			Exec(mock.Anything, `SELECT 1`).
			Return(pgconn.NewCommandTag("SELECT 1"), nil).
			Once()

		_, err := s.Exec(t.Context(), `SELECT 1`)
		require.NoError(t, err)
	})
}

func TestObserver_WrapTxOperations(t *testing.T) {
	t.Parallel()

	t.Run("Exec and Query emit operations with shard info", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		cm.pgxTxMock.EXPECT().
			Exec(mock.Anything, `UPDATE users SET name = $1`, mock.Anything).
			Return(pgconn.NewCommandTag("UPDATE 1"), nil).Once()
		_, err := tx.Exec(t.Context(), `UPDATE users SET name = $1`, "Alice")
		require.NoError(t, err)

		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Close().Return().Once()
		cm.pgxTxMock.EXPECT().
			Query(mock.Anything, `SELECT * FROM users`).
			Return(rows, nil).Once()
		got, err := tx.Query(t.Context(), `SELECT * FROM users`)
		require.NoError(t, err)
		require.Same(t, rows, got)
		got.Close()

		events := o.snapshot()
		require.Len(t, events, 2)
		for _, ev := range events {
			require.Equal(t, pgxsm.ShardID(0), ev.info.ShardID)
			require.Equal(t, "shard-1", ev.info.ShardName)
			require.Equal(t, pgxsm.RoleMaster, ev.info.Role)
			require.NoError(t, ev.err)
			require.Equal(t, 1, ev.finishes)
		}
		require.Equal(t, pgxsm.OpExec, events[0].info.Operation)
		require.Equal(t, pgxsm.OpQuery, events[1].info.Operation)
	})

	t.Run("QueryRow finishes on Scan", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		cm.pgxTxMock.EXPECT().QueryRow(mock.Anything, `SELECT name FROM users`).Return(cm.pgxRowMock).Once()
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(assert.AnError).Once()

		row := tx.QueryRow(t.Context(), `SELECT name FROM users`)
		require.NotNil(t, row)
		require.Len(t, o.snapshot(), 1)
		require.ErrorIs(t, row.Scan(new(string)), assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxsm.OpQueryRow, events[0].info.Operation)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("Commit Rollback and nested Begin emit operations", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		cm.pgxTxMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		sub, err := tx.Begin(t.Context())
		require.NoError(t, err)
		require.NotNil(t, sub)

		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil).Once()
		require.NoError(t, sub.Rollback(t.Context()))

		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil).Once()
		require.NoError(t, tx.Commit(t.Context()))

		events := o.snapshot()
		require.Len(t, events, 3)
		require.Equal(t, pgxsm.OpBegin, events[0].info.Operation)
		require.Equal(t, pgxsm.OpRollback, events[1].info.Operation)
		require.Equal(t, pgxsm.OpCommit, events[2].info.Operation)
		for _, ev := range events {
			require.Equal(t, pgxsm.ShardID(0), ev.info.ShardID)
			require.Equal(t, "shard-1", ev.info.ShardName)
		}
	})

	t.Run("Prepare and CopyFrom emit operations", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		cm.pgxTxMock.EXPECT().
			Prepare(mock.Anything, "stmt1", `SELECT 1`).
			Return(&pgconn.StatementDescription{Name: "stmt1"}, nil).Once()
		sd, err := tx.Prepare(t.Context(), "stmt1", `SELECT 1`)
		require.NoError(t, err)
		require.Equal(t, "stmt1", sd.Name)

		cm.pgxTxMock.EXPECT().
			CopyFrom(mock.Anything, pgx.Identifier{"users"}, []string{"id"}, nil).
			Return(int64(1), nil).Once()
		n, err := tx.CopyFrom(t.Context(), pgx.Identifier{"users"}, []string{"id"}, nil)
		require.NoError(t, err)
		require.Equal(t, int64(1), n)

		events := o.snapshot()
		require.Len(t, events, 2)
		require.Equal(t, pgxsm.OpPrepare, events[0].info.Operation)
		require.Equal(t, pgxsm.OpCopyFrom, events[1].info.Operation)
	})

	t.Run("SendBatch wraps results and finishes on Close", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		br := mocks.NewPgxBatchResultsMock(t)
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(br).Once()
		br.EXPECT().Close().Return(nil).Once()

		batch := &pgx.Batch{}
		batch.Queue(`SELECT 1`)
		got := tx.SendBatch(t.Context(), batch)
		require.NotNil(t, got)
		require.NotSame(t, br, got)
		require.Len(t, o.snapshot(), 1)
		require.NoError(t, got.Close())

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxsm.OpSendBatch, events[0].info.Operation)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch nil batch emits error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		got := tx.SendBatch(t.Context(), nil)
		require.Error(t, got.Close())

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Error(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})
}

func TestObserver_RunBatch(t *testing.T) {
	t.Parallel()

	newBatch := func(b *pgx.Batch) {
		b.Queue(`SELECT 1`)
		b.Queue(`SELECT 2`)
	}

	t.Run("success with tx emits one batch operation", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil)
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil)
		cm.connMock.EXPECT().Release()

		err := cm.RunBatch(t.Context(), 0, newBatch, func(pgx.BatchResults, int) error { return nil })
		require.NoError(t, err)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxsm.OperationInfo{
			Operation: pgxsm.OpBatch,
			ShardID:   0,
			ShardName: "shard-1",
			Role:      pgxsm.RoleMaster,
			BatchSize: 2,
		}, events[0].info)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("consume error is passed to finish", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		cm.setBatchTx(false)

		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.connMock.EXPECT().Release()

		err := cm.RunBatch(t.Context(), 0, newBatch, func(pgx.BatchResults, int) error { return assert.AnError })
		require.ErrorIs(t, err, assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("pool error is observed with batch size", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)

		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(1), pgxsm.RoleMaster).Return(nil, assert.AnError)

		err := cm.RunBatch(t.Context(), 1, newBatch, func(pgx.BatchResults, int) error { return nil })
		require.ErrorIs(t, err, assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxsm.ShardID(1), events[0].info.ShardID)
		require.Equal(t, "shard-2", events[0].info.ShardName)
		require.Equal(t, 2, events[0].info.BatchSize)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("observed context is passed through RunBatch", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{
			onStart: func(ctx context.Context, _ pgxsm.OperationInfo) context.Context {
				return context.WithValue(ctx, observeCtxKey{}, "observed")
			},
		}
		pgxsm.WithObserver(o)(cm.Client)
		cm.setBatchTx(false)

		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.MatchedBy(func(ctx context.Context) bool {
			return ctx.Value(observeCtxKey{}) == "observed"
		})).Return(cm.connMock, nil)
		cm.connMock.EXPECT().SendBatch(mock.MatchedBy(func(ctx context.Context) bool {
			return ctx.Value(observeCtxKey{}) == "observed"
		}), mock.Anything).Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.connMock.EXPECT().Release()

		require.NoError(t, cm.RunBatch(t.Context(), 0, newBatch, func(pgx.BatchResults, int) error { return nil }))
	})

	t.Run("panic in consume is reported and repanicked", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)
		cm.setBatchTx(false)

		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.connMock.EXPECT().Release()

		require.Panics(t, func() {
			_ = cm.RunBatch(t.Context(), 0, newBatch, func(pgx.BatchResults, int) error {
				panic("boom")
			})
		})

		events := o.snapshot()
		require.Len(t, events, 1)
		require.ErrorContains(t, events[0].err, "panic in batch on shard shard-1 (0)")
		require.Equal(t, 1, events[0].finishes)
	})
}

func TestClient_Ping(t *testing.T) {
	t.Parallel()

	t.Run("success observes each shard", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)

		pool2 := mocks.NewPoolMock(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(1), pgxsm.RoleMaster).Return(pool2, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(2), pgxsm.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(3), pgxsm.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.poolMock.EXPECT().Ping(mock.Anything).Return(nil).Times(3)
		pool2.EXPECT().Ping(mock.Anything).Return(nil).Once()

		require.NoError(t, cm.Ping(t.Context()))

		events := o.snapshot()
		require.Len(t, events, 4)
		for _, ev := range events {
			require.Equal(t, pgxsm.OpPing, ev.info.Operation)
			require.Equal(t, pgxsm.RoleMaster, ev.info.Role)
			require.NoError(t, ev.err)
			require.Equal(t, 1, ev.finishes)
		}
	})

	t.Run("pool and ping errors are joined and observed per shard", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxsm.WithObserver(o)(cm.Client)

		poolErr := assert.AnError
		pingErr := assert.AnError
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(nil, poolErr).Once()
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(1), pgxsm.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(2), pgxsm.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(3), pgxsm.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.poolMock.EXPECT().Ping(mock.Anything).Return(pingErr).Times(3)

		err := cm.Ping(t.Context())
		require.ErrorIs(t, err, poolErr)
		require.ErrorIs(t, err, pingErr)

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Shards(), 4)

		events := o.snapshot()
		require.Len(t, events, 4)
		for _, ev := range events {
			require.Error(t, ev.err)
			require.Equal(t, 1, ev.finishes)
		}
	})
}
