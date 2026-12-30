package pgxsm_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/s-ilyin/pgxsm/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func mustShard(t *testing.T, cm *clientMock, id pgxsm.ShardID) *pgxsm.Shard {
	t.Helper()
	cm.wrapPoolMock.EXPECT().GetPool(id, pgxsm.RoleMaster).Return(cm.poolMock, nil)
	s, err := cm.ResolveID(id)
	require.NoError(t, err)
	return s
}

func TestShardHandle(t *testing.T) {
	t.Parallel()

	t.Run("metadata", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 2)
		require.Equal(t, pgxsm.ShardID(2), s.ID())
		require.Equal(t, "shard-3", s.Name())
		require.Equal(t, pgxsm.RoleMaster, s.Role())
	})

	t.Run("Exec", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		cm.poolMock.EXPECT().
			Exec(mock.Anything, `INSERT INTO users (name) VALUES ($1)`, []any{"Alice"}).
			Return(pgconn.NewCommandTag("INSERT 1"), nil)

		tag, err := s.Exec(t.Context(), `INSERT INTO users (name) VALUES ($1)`, "Alice")
		require.NoError(t, err)
		require.Equal(t, "INSERT 1", tag.String())
	})

	t.Run("Exec error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		cm.poolMock.EXPECT().Exec(mock.Anything, mock.Anything, mock.Anything).Return(pgconn.CommandTag{}, assert.AnError)

		_, err := s.Exec(t.Context(), "SELECT 1")
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("Query", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Close().Return().Once()
		cm.poolMock.EXPECT().Query(mock.Anything, "SELECT 1").Return(rows, nil)

		got, err := s.Query(t.Context(), "SELECT 1")
		require.NoError(t, err)
		require.NotNil(t, got)
		got.Close()
	})

	t.Run("Query nil rows", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		cm.poolMock.EXPECT().Query(mock.Anything, "SELECT 1").Return(nil, nil)

		got, err := s.Query(t.Context(), "SELECT 1")
		require.NoError(t, err)
		require.Nil(t, got)
		if got != nil {
			got.Close()
		}
	})

	t.Run("Query error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		cm.poolMock.EXPECT().Query(mock.Anything, "SELECT 1").Return(nil, assert.AnError)

		got, err := s.Query(t.Context(), "SELECT 1")
		require.ErrorIs(t, err, assert.AnError)
		require.Nil(t, got)
		if got != nil {
			got.Close()
		}
	})

	t.Run("QueryRow", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		cm.poolMock.EXPECT().QueryRow(mock.Anything, "SELECT 1").Return(cm.pgxRowMock)
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(nil).Once()

		row := s.QueryRow(t.Context(), "SELECT 1")
		require.NoError(t, row.Scan(new(int)))
	})

	t.Run("QueryRow nil row", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		cm.poolMock.EXPECT().QueryRow(mock.Anything, "SELECT 1").Return(nil)

		row := s.QueryRow(t.Context(), "SELECT 1")
		require.Nil(t, row)
	})

	t.Run("QueryRow closed client returns error row", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))

		row := s.QueryRow(t.Context(), "SELECT 1")
		require.ErrorIs(t, row.Scan(), pgxsm.ErrClientClosed)
	})

	t.Run("SendBatch clones input and does not mutate it", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(1), pgxsm.RoleMaster).Return(cm.poolMock, nil)

		br0 := mocks.NewPgxBatchResultsMock(t)
		br1 := mocks.NewPgxBatchResultsMock(t)
		br0.EXPECT().Close().Return(nil).Once()
		br1.EXPECT().Close().Return(nil).Once()

		cm.poolMock.EXPECT().
			SendBatch(mock.Anything, mock.MatchedBy(func(b *pgx.Batch) bool {
				return b.Len() == 1 && b.QueuedQueries[0].SQL == `DELETE FROM users WHERE id = $1`
			})).
			Return(br0).Once()
		cm.poolMock.EXPECT().
			SendBatch(mock.Anything, mock.MatchedBy(func(b *pgx.Batch) bool {
				return b.Len() == 1 && b.QueuedQueries[0].SQL == `DELETE FROM users WHERE id = $1`
			})).
			Return(br1).Once()

		s0, err := cm.ResolveID(0)
		require.NoError(t, err)
		s1, err := cm.ResolveID(1)
		require.NoError(t, err)

		batch := &pgx.Batch{}
		batch.Queue(`DELETE FROM users WHERE id = $1`, 42)

		require.NoError(t, s0.SendBatch(t.Context(), batch).Close())
		require.NoError(t, s1.SendBatch(t.Context(), batch).Close())

		require.Equal(t, `DELETE FROM users WHERE id = $1`, batch.QueuedQueries[0].SQL)
		require.Equal(t, []any{42}, batch.QueuedQueries[0].Arguments)
	})

	t.Run("SendBatch nil batch", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)

		br := s.SendBatch(t.Context(), nil)
		require.ErrorContains(t, br.Close(), "batch is nil")
	})

	t.Run("SendBatch nil batch with observer", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		var observedErr error
		pgxsm.WithObserver(pgxsm.ObserverFunc(func(ctx context.Context, _ pgxsm.OperationInfo) (context.Context, func(error)) {
			return ctx, func(err error) { observedErr = err }
		}))(cm.Client)
		s := mustShard(t, cm, 0)
		br := s.SendBatch(t.Context(), nil)
		require.ErrorContains(t, br.Close(), "batch is nil")
		require.ErrorContains(t, observedErr, "batch is nil")
	})

	t.Run("Begin returns wrapped tx", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 1)
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)

		tx, err := s.Begin(t.Context())
		require.NoError(t, err)
		inner, id, name, ok := pgxsm.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Same(t, cm.pgxTxMock, inner)
		require.Equal(t, pgxsm.ShardID(1), id)
		require.Equal(t, "shard-2", name)
	})

	t.Run("Begin error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(nil, assert.AnError)

		_, err := s.Begin(t.Context())
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("BeginTx returns wrapped tx", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 1)
		opts := pgx.TxOptions{IsoLevel: pgx.Serializable}
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil)

		tx, err := s.BeginTx(t.Context(), opts)
		require.NoError(t, err)
		_, id, _, ok := pgxsm.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Equal(t, pgxsm.ShardID(1), id)
	})

	t.Run("BeginTx error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		s := mustShard(t, cm, 0)
		opts := pgx.TxOptions{}
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(nil, assert.AnError)

		_, err := s.BeginTx(t.Context(), opts)
		require.ErrorIs(t, err, assert.AnError)
	})
}
