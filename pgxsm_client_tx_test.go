package pgxsm_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestClient_BeginShard(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)

		tx, err := cm.BeginShard(t.Context(), 0)
		require.NoError(t, err)
		_, id, _, ok := pgxsm.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Equal(t, pgxsm.ShardID(0), id)
	})

	t.Run("resolve error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.BeginShard(t.Context(), 99)
		require.Error(t, err)
	})

	t.Run("begin error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(nil, assert.AnError)

		_, err := cm.BeginShard(t.Context(), 0)
		require.ErrorIs(t, err, assert.AnError)
	})
}

func TestClient_BeginTxShard(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(1), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		opts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead}
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil)

		tx, err := cm.BeginTxShard(t.Context(), 1, opts)
		require.NoError(t, err)
		_, id, _, ok := pgxsm.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Equal(t, pgxsm.ShardID(1), id)
	})

	t.Run("resolve error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.BeginTxShard(t.Context(), 99, pgx.TxOptions{})
		require.Error(t, err)
	})

	t.Run("begin error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.wrapPoolMock.EXPECT().GetPool(pgxsm.ShardID(0), pgxsm.RoleMaster).Return(cm.poolMock, nil)
		opts := pgx.TxOptions{}
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(nil, assert.AnError)

		_, err := cm.BeginTxShard(t.Context(), 0, opts)
		require.ErrorIs(t, err, assert.AnError)
	})
}

func TestClient_BeginPrehasher(t *testing.T) {
	t.Parallel()

	key := testPrehasher("user-42")

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		id, err := cm.ShardForKey(key.Prehash())
		require.NoError(t, err)
		cm.wrapPoolMock.EXPECT().GetPool(id, pgxsm.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)

		tx, err := cm.BeginPrehasher(t.Context(), key)
		require.NoError(t, err)
		_, gotID, _, ok := pgxsm.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Equal(t, id, gotID)
	})

	t.Run("nil key", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.BeginPrehasher(t.Context(), nil)
		require.Error(t, err)
	})
}

func TestClient_BeginTxPrehasher(t *testing.T) {
	t.Parallel()

	key := testPrehasher("user-42")

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		id, err := cm.ShardForKey(key.Prehash())
		require.NoError(t, err)
		cm.wrapPoolMock.EXPECT().GetPool(id, pgxsm.RoleMaster).Return(cm.poolMock, nil)
		opts := pgx.TxOptions{IsoLevel: pgx.Serializable}
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil)

		tx, err := cm.BeginTxPrehasher(t.Context(), key, opts)
		require.NoError(t, err)
		_, gotID, _, ok := pgxsm.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Equal(t, id, gotID)
	})

	t.Run("nil key", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.BeginTxPrehasher(t.Context(), nil, pgx.TxOptions{})
		require.Error(t, err)
	})
}
