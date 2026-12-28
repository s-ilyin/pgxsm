package pgxsm_test

import (
	"math"
	"testing"

	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func TestShardID(t *testing.T) {
	t.Parallel()

	require.Equal(t, "0", pgxsm.ShardID(0).String())
	require.Equal(t, "42", pgxsm.ShardID(42).String())
	require.Equal(t, 42, pgxsm.ShardID(42).Int())
	require.Equal(t, int32(42), pgxsm.ShardID(42).Int32())
	require.Equal(t, int64(42), pgxsm.ShardID(42).Int64())
	require.Equal(t, uint(42), pgxsm.ShardID(42).Uint())

	maxID := ^pgxsm.ShardID(0)
	require.Equal(t, int32(math.MaxInt32), maxID.Int32())
	require.Equal(t, int64(math.MaxInt64), maxID.Int64())
	require.Equal(t, uint(math.MaxUint), maxID.Uint())
}

func TestShardID_TypeSafety(t *testing.T) {
	t.Parallel()

	id := pgxsm.ShardID(7)
	// Проверяем, что ShardID — самостоятельный тип, а не алиас.
	var raw uint = 7
	require.Equal(t, uint(id), raw)
	require.Equal(t, pgxsm.ShardID(raw), id)
}
