package pgxsm_test

import (
	"testing"

	"github.com/s-ilyin/pgxsm"
	"github.com/s-ilyin/pgxsm/mocks"
	"github.com/stretchr/testify/require"
)

// --- Тесты GetPool ---

func TestWrapPool_GetPool(t *testing.T) {
	t.Parallel()

	t.Run("returns pool for existing shard", func(t *testing.T) {
		t.Parallel()
		mockPool := mocks.NewPoolMock(t)
		wp := pgxsm.NewWrapPoolForTest(map[pgxsm.ShardID]pgxsm.Pool{
			0: mockPool,
		})

		pool, err := wp.GetPool(0, pgxsm.RoleMaster)
		require.NoError(t, err)
		require.Same(t, mockPool, pool)
	})

	t.Run("returns error for missing shard", func(t *testing.T) {
		t.Parallel()
		wp := pgxsm.NewWrapPoolForTest(map[pgxsm.ShardID]pgxsm.Pool{})

		pool, err := wp.GetPool(42, pgxsm.RoleMaster)
		require.Error(t, err)
		require.Nil(t, pool)
		require.Contains(t, err.Error(), "shard 42 not found")
	})
}

// --- Тесты Close ---

func TestWrapPool_Close(t *testing.T) {
	t.Parallel()

	t.Run("closes all pools", func(t *testing.T) {
		t.Parallel()
		pool1 := mocks.NewPoolMock(t)
		pool2 := mocks.NewPoolMock(t)

		pool1.EXPECT().Close().Once()
		pool2.EXPECT().Close().Once()

		wp := pgxsm.NewWrapPoolForTest(map[pgxsm.ShardID]pgxsm.Pool{
			0: pool1,
			1: pool2,
		})

		wp.Close()
		require.Nil(t, pgxsm.WrapPoolPoolsForTest(wp)) // карта очищена
	})

	t.Run("close empty wrapPool is safe", func(t *testing.T) {
		t.Parallel()
		wp := pgxsm.NewWrapPoolForTest(map[pgxsm.ShardID]pgxsm.Pool{})
		wp.Close()
		require.Nil(t, pgxsm.WrapPoolPoolsForTest(wp))
	})
}
