package pgxsm_test

import (
	"fmt"
	"testing"

	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func routerShards() []pgxsm.ShardSpec {
	return []pgxsm.ShardSpec{
		{ID: 0, Name: "shard-1"},
		{ID: 1, Name: "shard-2"},
		{ID: 2, Name: "shard-3"},
		{ID: 3, Name: "shard-4"},
	}
}

func TestNewRouter(t *testing.T) {
	t.Parallel()

	t.Run("no shards", func(t *testing.T) {
		t.Parallel()
		r, err := pgxsm.NewRouterForTest(nil)
		require.Error(t, err)
		require.Nil(t, r)
		require.Contains(t, err.Error(), "no shards")
	})

	t.Run("empty name", func(t *testing.T) {
		t.Parallel()
		_, err := pgxsm.NewRouterForTest([]pgxsm.ShardSpec{{ID: 0}})
		require.Error(t, err)
		require.Contains(t, err.Error(), "name empty")
	})

	t.Run("duplicate name", func(t *testing.T) {
		t.Parallel()
		_, err := pgxsm.NewRouterForTest([]pgxsm.ShardSpec{
			{ID: 0, Name: "shard-1"},
			{ID: 1, Name: "shard-1"},
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "duplicate shard name")
	})

	t.Run("duplicate id", func(t *testing.T) {
		t.Parallel()
		_, err := pgxsm.NewRouterForTest([]pgxsm.ShardSpec{
			{ID: 0, Name: "shard-1"},
			{ID: 0, Name: "shard-2"},
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "duplicate shard id")
	})

	t.Run("clones shards and sorts ids", func(t *testing.T) {
		t.Parallel()
		shards := []pgxsm.ShardSpec{
			{ID: 9, Name: "shard-9"},
			{ID: 2, Name: "shard-2"},
			{ID: 5, Name: "shard-5"},
		}
		r, err := pgxsm.NewRouterForTest(shards)
		require.NoError(t, err)
		require.Equal(t, pgxsm.RendezvousHashVersion, r.Version())
		require.Equal(t, []pgxsm.ShardID{2, 5, 9}, r.Shards())

		// Возвращённый слайс — копия, изменение не влияет на роутер.
		ids := r.Shards()
		ids[0] = 100
		require.Equal(t, []pgxsm.ShardID{2, 5, 9}, r.Shards())

		// Исходный слайс тоже не влияет на роутер.
		shards[0].Name = "changed"
		require.Equal(t, []pgxsm.ShardID{2, 5, 9}, r.Shards())
	})
}

func TestRouter_Nil(t *testing.T) {
	t.Parallel()

	var r *pgxsm.Router
	require.Nil(t, r.Shards())
	require.Equal(t, pgxsm.RendezvousHashVersion, r.Version())
	_, err := r.ShardForKey([]byte("key"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "no shards")
}

func TestRouter_ShardForKey(t *testing.T) {
	t.Parallel()

	t.Run("single shard", func(t *testing.T) {
		t.Parallel()
		r, err := pgxsm.NewRouterForTest([]pgxsm.ShardSpec{{ID: 42, Name: "only"}})
		require.NoError(t, err)
		for i := range 100 {
			id, err := r.ShardForKey([]byte(fmt.Sprintf("key-%d", i)))
			require.NoError(t, err)
			require.Equal(t, pgxsm.ShardID(42), id)
		}
	})

	t.Run("empty prehash", func(t *testing.T) {
		t.Parallel()
		r, err := pgxsm.NewRouterForTest(routerShards())
		require.NoError(t, err)
		id, err := r.ShardForKey(nil)
		require.NoError(t, err)
		require.Less(t, id, pgxsm.ShardID(4))
	})

	t.Run("order independent", func(t *testing.T) {
		t.Parallel()
		shards := routerShards()
		reordered := []pgxsm.ShardSpec{shards[3], shards[1], shards[0], shards[2]}

		r1, err := pgxsm.NewRouterForTest(shards)
		require.NoError(t, err)
		r2, err := pgxsm.NewRouterForTest(reordered)
		require.NoError(t, err)

		for i := range 1000 {
			key := []byte(fmt.Sprintf("user:%d", i))
			id1, err := r1.ShardForKey(key)
			require.NoError(t, err)
			id2, err := r2.ShardForKey(key)
			require.NoError(t, err)
			require.Equal(t, id1, id2)
		}
	})

	t.Run("deterministic", func(t *testing.T) {
		t.Parallel()
		r, err := pgxsm.NewRouterForTest(routerShards())
		require.NoError(t, err)
		for i := range 100 {
			key := []byte(fmt.Sprintf("key-%d", i))
			want, err := r.ShardForKey(key)
			require.NoError(t, err)
			got, err := r.ShardForKey(key)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	})

	t.Run("golden mapping is stable for hash version", func(t *testing.T) {
		t.Parallel()
		r, err := pgxsm.NewRouterForTest(routerShards())
		require.NoError(t, err)

		want := map[string]pgxsm.ShardID{
			"user:1": 3,
			"user:2": 3,
			"user:3": 1,
			"user:4": 0,
			"user:5": 3,
			"":       2,
		}
		for key, wantID := range want {
			got, err := r.ShardForKey([]byte(key))
			require.NoError(t, err)
			require.Equal(t, wantID, got, "key %q", key)
		}
	})

	t.Run("adding shard moves only keys that belong to new shard", func(t *testing.T) {
		t.Parallel()
		const keys = 2000

		oldShards := []pgxsm.ShardSpec{
			{ID: 0, Name: "shard-1"},
			{ID: 1, Name: "shard-2"},
			{ID: 2, Name: "shard-3"},
		}
		newShards := append(append([]pgxsm.ShardSpec(nil), oldShards...), pgxsm.ShardSpec{ID: 3, Name: "shard-4"})

		oldRouter, err := pgxsm.NewRouterForTest(oldShards)
		require.NoError(t, err)
		newRouter, err := pgxsm.NewRouterForTest(newShards)
		require.NoError(t, err)

		moved := 0
		for i := range keys {
			key := []byte(fmt.Sprintf("user:%d", i))
			oldID, err := oldRouter.ShardForKey(key)
			require.NoError(t, err)
			newID, err := newRouter.ShardForKey(key)
			require.NoError(t, err)
			if oldID != newID {
				moved++
				require.Equal(t, pgxsm.ShardID(3), newID)
			}
		}
		require.Positive(t, moved)
		require.Less(t, moved, keys/2)
	})

	t.Run("removing shard keeps keys on healthy shards", func(t *testing.T) {
		t.Parallel()
		const keys = 2000

		oldRouter, err := pgxsm.NewRouterForTest(routerShards())
		require.NoError(t, err)
		newRouter, err := pgxsm.NewRouterForTest([]pgxsm.ShardSpec{
			{ID: 0, Name: "shard-1"},
			{ID: 1, Name: "shard-2"},
			{ID: 3, Name: "shard-4"},
		})
		require.NoError(t, err)

		removedKeys := 0
		for i := range keys {
			key := []byte(fmt.Sprintf("user:%d", i))
			oldID, err := oldRouter.ShardForKey(key)
			require.NoError(t, err)
			newID, err := newRouter.ShardForKey(key)
			require.NoError(t, err)
			if oldID == 2 {
				removedKeys++
				require.NotEqual(t, pgxsm.ShardID(2), newID)
				continue
			}
			require.Equal(t, oldID, newID)
		}
		require.Positive(t, removedKeys)
	})
}

func TestRouter_Distribution(t *testing.T) {
	t.Parallel()

	r, err := pgxsm.NewRouterForTest(routerShards())
	require.NoError(t, err)

	const keys = 4000
	counts := make(map[pgxsm.ShardID]int)
	for i := range keys {
		id, err := r.ShardForKey([]byte(fmt.Sprintf("user:%d", i)))
		require.NoError(t, err)
		counts[id]++
	}
	for _, shard := range routerShards() {
		require.Positive(t, counts[shard.ID])
	}
}
