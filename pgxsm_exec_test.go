package pgxsm_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var _ pgxsm.BatchRunner = (*fakeRunner)(nil)

func TestExec(t *testing.T) {
	t.Parallel()

	type testItem struct {
		ID   string
		Name string
	}

	prehasher := func(i testItem) []byte { return []byte(i.ID) }
	queryBuilder := func(i testItem) (string, []any) {
		return `INSERT INTO users (id, name) VALUES ($1, $2)`, []any{i.ID, i.Name}
	}

	t.Run("success single shard", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		items := []testItem{{ID: "1", Name: "Alice"}}

		db.run = func(
			_ context.Context,
			_ pgxsm.ShardID,
			queries []queuedQuery,
			consume func(pgx.BatchResults, int) error,
		) error {
			require.Len(t, queries, 1)
			require.Equal(t, `INSERT INTO users (id, name) VALUES ($1, $2)`, queries[0].SQL)
			require.Equal(t, []any{"1", "Alice"}, queries[0].Args)
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{tag: pgconn.NewCommandTag("INSERT 1")}}}, len(queries))
		}

		result, err := pgxsm.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 1, result.Total)
		require.Equal(t, int64(1), result.RowsAffected)
		require.Contains(t, result.BatchResults, pgxsm.ShardID(0))
		require.Equal(t, "shard-1", result.BatchResults[0].ShardName)
		require.Len(t, result.BatchResults[0].CommandTags, 1)
		require.NoError(t, result.BatchResults.Err())
	})

	t.Run("success multiple shards", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1", "shard-2")
		k1, k2 := db.twoKeysForDifferentShards(t)
		id1, id2 := db.shardFor(t, k1), db.shardFor(t, k2)

		items := []testItem{{ID: k1, Name: "Alice"}, {ID: k2, Name: "Bob"}}
		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			results := make([]*fakeQueryResult, len(queries))
			for i := range results {
				results[i] = &fakeQueryResult{tag: pgconn.NewCommandTag("INSERT 1")}
			}
			return consume(&fakeBatchResults{results: results}, len(queries))
		}

		result, err := pgxsm.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 2, result.Total)
		require.Equal(t, int64(2), result.RowsAffected)
		require.Contains(t, result.BatchResults, id1)
		require.Contains(t, result.BatchResults, id2)
		require.NoError(t, result.BatchResults.Err())
		require.NoError(t, result.Err())
	})

	t.Run("empty items", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		result, err := pgxsm.Exec(t.Context(), db, []testItem{}, prehasher, queryBuilder)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 0, result.Total)
		require.Equal(t, int64(0), result.RowsAffected)
		require.Empty(t, result.BatchResults)
	})

	t.Run("routing error", func(t *testing.T) {
		t.Parallel()
		items := []testItem{{ID: "1", Name: "Alice"}}
		db := newFakeRunner(t, "shard-1")
		db.router = nil // ShardForKey вернёт ошибку

		result, err := pgxsm.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.Error(t, err)
		require.Contains(t, err.Error(), "routing error")
		require.Nil(t, result)
	})

	t.Run("get pool error is returned", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		items := []testItem{{ID: "1", Name: "Alice"}}
		db.run = func(context.Context, pgxsm.ShardID, []queuedQuery, func(pgx.BatchResults, int) error) error {
			return assert.AnError
		}

		result, err := pgxsm.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
		require.NotNil(t, result)
		require.Contains(t, result.BatchResults, pgxsm.ShardID(0))
		require.Error(t, result.BatchResults[0].Err)
		require.Error(t, result.BatchResults.Err())
		require.ErrorIs(t, result.Err(), assert.AnError)
	})

	t.Run("exec error", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		items := []testItem{{ID: "1", Name: "Alice"}}
		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{err: assert.AnError}}}, len(queries))
		}

		result, err := pgxsm.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
		require.NotNil(t, result)
		require.Contains(t, result.BatchResults, pgxsm.ShardID(0))
		require.Error(t, result.BatchResults[0].Err)
		require.Equal(t, 0, result.Total)
		require.Equal(t, int64(0), result.RowsAffected)
	})

	t.Run("error on one shard does not lose results of another", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1", "shard-2")
		k1, k2 := db.twoKeysForDifferentShards(t)
		id1, id2 := db.shardFor(t, k1), db.shardFor(t, k2)

		items := []testItem{{ID: k1, Name: "Alice"}, {ID: k2, Name: "Bob"}}

		db.run = func(_ context.Context, shard pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			if shard == id2 {
				return assert.AnError
			}
			results := make([]*fakeQueryResult, len(queries))
			for i := range results {
				results[i] = &fakeQueryResult{tag: pgconn.NewCommandTag("INSERT 1")}
			}
			return consume(&fakeBatchResults{results: results}, len(queries))
		}

		result, err := pgxsm.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 1, result.Total)
		require.Equal(t, int64(1), result.RowsAffected)
		require.NoError(t, result.BatchResults[id1].Err)
		require.Error(t, result.BatchResults[id2].Err)
	})

	t.Run("prehasher nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		result, err := pgxsm.Exec(t.Context(), db, []testItem{}, nil, queryBuilder)
		require.Error(t, err)
		require.Nil(t, result)
	})

	t.Run("query nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		result, err := pgxsm.Exec(t.Context(), db, []testItem{}, prehasher, nil)
		require.Error(t, err)
		require.Nil(t, result)
	})

	t.Run("nil runner", func(t *testing.T) {
		t.Parallel()

		result, err := pgxsm.Exec(t.Context(), nil, []testItem{}, prehasher, queryBuilder)
		require.Error(t, err)
		require.Nil(t, result)
	})
}
