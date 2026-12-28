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

func TestClient_ExecShard(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().
			Exec(mock.Anything, "DELETE FROM users WHERE id = $1", []any{42}).
			Return(pgconn.NewCommandTag("DELETE 1"), nil)

		tag, err := cm.ExecShard(t.Context(), 0, "DELETE FROM users WHERE id = $1", 42)
		require.NoError(t, err)
		require.Equal(t, "DELETE 1", tag.String())
	})

	t.Run("resolve error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.ExecShard(t.Context(), 99, "SELECT 1")
		require.Error(t, err)
		require.Contains(t, err.Error(), "not found")
	})

	t.Run("pool error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(nil, pgxsm.ErrRoleUnavailable)

		_, err := cm.ExecShard(t.Context(), 0, "SELECT 1")
		require.ErrorIs(t, err, pgxsm.ErrRoleUnavailable)
	})
}

func TestClient_QueryShard(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(1), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Close().Return().Once()
		cm.poolMock.EXPECT().Query(mock.Anything, "SELECT 1").Return(rows, nil)

		got, err := cm.QueryShard(t.Context(), 1, "SELECT 1")
		require.NoError(t, err)
		require.NotNil(t, got)
		got.Close()
	})

	t.Run("resolve error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		got, err := cm.QueryShard(t.Context(), 99, "SELECT 1")
		require.Error(t, err)
		require.Nil(t, got)
		if got != nil {
			got.Close()
		}
	})
}

func TestClient_QueryRowShard(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(1), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().QueryRow(mock.Anything, "SELECT 1").Return(cm.pgxRowMock)
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(nil).Once()

		row := cm.QueryRowShard(t.Context(), 1, "SELECT 1")
		require.NoError(t, row.Scan(new(int)))
	})

	t.Run("resolve error returned on Scan", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		row := cm.QueryRowShard(t.Context(), 99, "SELECT 1")
		err := row.Scan()
		require.Error(t, err)
		require.Contains(t, err.Error(), "not found")
	})
}

func TestClient_SendBatchShard(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		brMock := mocks.NewPgxBatchResultsMock(t)
		brMock.EXPECT().Close().Return(nil).Once()
		cm.poolMock.EXPECT().
			SendBatch(mock.Anything, mock.MatchedBy(func(b *pgx.Batch) bool {
				return b.Len() == 1 && b.QueuedQueries[0].SQL == "SELECT 1"
			})).
			Return(brMock)

		batch := &pgx.Batch{}
		batch.Queue("SELECT 1")
		br := cm.SendBatchShard(t.Context(), 0, batch)
		require.NoError(t, br.Close())
	})

	t.Run("resolve error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		batch := &pgx.Batch{}
		batch.Queue("SELECT 1")
		br := cm.SendBatchShard(t.Context(), 99, batch)
		require.Error(t, br.Close())
	})

	t.Run("nil batch", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)

		br := cm.SendBatchShard(t.Context(), 0, nil)
		require.ErrorContains(t, br.Close(), "batch is nil")
	})
}

func TestClient_PrehasherOperations(t *testing.T) {
	t.Parallel()

	key := testPrehasher("user-42")

	t.Run("ExecPrehasher", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		id, err := cm.ShardForKey(key.Prehash())
		require.NoError(t, err)
		cm.wrapPoolMock.EXPECT().GetPool(id, pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().
			Exec(mock.Anything, "DELETE FROM users WHERE id = $1", []any{"user-42"}).
			Return(pgconn.NewCommandTag("DELETE 1"), nil)

		tag, err := cm.ExecPrehasher(t.Context(), key, "DELETE FROM users WHERE id = $1", "user-42")
		require.NoError(t, err)
		require.Equal(t, int64(1), tag.RowsAffected())
	})

	t.Run("ExecPrehasher nil key", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.ExecPrehasher(t.Context(), nil, "SELECT 1")
		require.Error(t, err)
		require.Contains(t, err.Error(), "prehasher key is nil")
	})

	t.Run("QueryPrehasher", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		id, err := cm.ShardForKey(key.Prehash())
		require.NoError(t, err)
		cm.wrapPoolMock.EXPECT().GetPool(id, pgxsm.RoleMaster).Return(cm.poolMock, nil)
		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Close().Return().Once()
		cm.poolMock.EXPECT().Query(mock.Anything, "SELECT 1").Return(rows, nil)

		got, err := cm.QueryPrehasher(t.Context(), key, "SELECT 1")
		require.NoError(t, err)
		require.NotNil(t, got)
		got.Close()
	})

	t.Run("QueryRowPrehasher", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		id, err := cm.ShardForKey(key.Prehash())
		require.NoError(t, err)
		cm.wrapPoolMock.EXPECT().GetPool(id, pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().QueryRow(mock.Anything, "SELECT 1").Return(cm.pgxRowMock)
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(nil).Once()

		row := cm.QueryRowPrehasher(t.Context(), key, "SELECT 1")
		require.NoError(t, row.Scan(new(int)))
	})

	t.Run("QueryRowPrehasher nil key", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		row := cm.QueryRowPrehasher(t.Context(), nil, "SELECT 1")
		require.ErrorContains(t, row.Scan(), "prehasher key is nil")
	})
}

func TestClient_QueryRowObserverFinishOnScan(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	var finishedErr error
	finished := false
	pgxsm.WithObserver(pgxsm.ObserverFunc(func(ctx context.Context, info pgxsm.OperationInfo) (context.Context, func(error)) {
		require.Equal(t, pgxsm.OpQueryRow, info.Operation)
		return ctx, func(err error) {
			finished = true
			finishedErr = err
		}
	}))(cm.Client)
	cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
	cm.poolMock.EXPECT().QueryRow(mock.Anything, "SELECT 1").Return(cm.pgxRowMock)
	cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(assert.AnError).Once()

	row := cm.QueryRowShard(t.Context(), 0, "SELECT 1")
	require.False(t, finished)
	require.ErrorIs(t, row.Scan(new(int)), assert.AnError)
	require.True(t, finished)
	require.ErrorIs(t, finishedErr, assert.AnError)
}
