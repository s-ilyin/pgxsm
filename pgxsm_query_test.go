package pgxsm_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxsm"
	"github.com/s-ilyin/pgxsm/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// newTestRows возвращает мок pgx.Rows с n успешными строками.
func newTestRows(t *testing.T, n int) *mocks.PgxRowsMock {
	t.Helper()
	rows := mocks.NewPgxRowsMock(t)
	if n > 0 {
		rows.EXPECT().Next().Return(true).Times(n)
		rows.EXPECT().Scan(mock.Anything).Return(nil).Times(n)
	}
	rows.EXPECT().Next().Return(false).Once()
	rows.EXPECT().Close().Return().Once()
	rows.EXPECT().Err().Return(nil).Once()
	return rows
}

func TestQuery(t *testing.T) {
	t.Parallel()

	type testItem struct {
		ID   string
		Name string
	}

	prehasher := func(i testItem) []byte { return []byte(i.ID) }
	queryBuilder := func(i testItem) (string, []any) {
		return `SELECT id FROM users WHERE name = $1`, []any{i.Name}
	}
	scanRows := func(rows pgx.Rows) (string, error) {
		var id string
		err := rows.Scan(&id)
		return id, err
	}

	t.Run("success single shard", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		src := []testItem{{ID: "1", Name: "Alice"}}

		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			require.Len(t, queries, 1)
			require.Equal(t, `SELECT id FROM users WHERE name = $1`, queries[0].SQL)
			require.Equal(t, []any{"Alice"}, queries[0].Args)
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{rows: newTestRows(t, 1)}}}, len(queries))
		}

		results, err := pgxsm.Query(t.Context(), db, src, prehasher, queryBuilder, scanRows)
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Len(t, db.recorded()[0], 1)
	})

	t.Run("success multiple rows returned", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		src := []testItem{{ID: "1", Name: "Alice"}}

		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{rows: newTestRows(t, 3)}}}, len(queries))
		}

		results, err := pgxsm.Query(t.Context(), db, src, prehasher, queryBuilder, scanRows)
		require.NoError(t, err)
		require.Len(t, results, 3)
	})

	t.Run("success multiple shards", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1", "shard-2")
		k1, k2 := db.twoKeysForDifferentShards(t)
		src := []testItem{{ID: k1, Name: "Alice"}, {ID: k2, Name: "Bob"}}

		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			results := make([]*fakeQueryResult, len(queries))
			for i := range results {
				results[i] = &fakeQueryResult{rows: newTestRows(t, 1)}
			}
			return consume(&fakeBatchResults{results: results}, len(queries))
		}

		results, err := pgxsm.Query(t.Context(), db, src, prehasher, queryBuilder, scanRows)
		require.NoError(t, err)
		require.Len(t, results, 2)
		recorded := db.recorded()
		require.Contains(t, recorded, pgxsm.ShardID(0))
		require.Contains(t, recorded, pgxsm.ShardID(1))
	})

	t.Run("empty result set (no rows) is not error", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		src := []testItem{{ID: "1", Name: "Alice"}}

		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{rows: newTestRows(t, 0)}}}, len(queries))
		}

		results, err := pgxsm.Query(t.Context(), db, src, prehasher, queryBuilder, scanRows)
		require.NoError(t, err)
		require.Empty(t, results)
	})

	t.Run("routing error", func(t *testing.T) {
		t.Parallel()
		src := []testItem{{ID: "1", Name: "Alice"}}
		db := newFakeRunner(t, "shard-1")
		db.router = nil

		_, err := pgxsm.Query(t.Context(), db, src, prehasher, queryBuilder, scanRows)
		require.Error(t, err)
		require.Contains(t, err.Error(), "routing error")
	})

	t.Run("run batch error", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		src := []testItem{{ID: "1", Name: "Alice"}}
		db.run = func(context.Context, pgxsm.ShardID, []queuedQuery, func(pgx.BatchResults, int) error) error {
			return assert.AnError
		}

		_, err := pgxsm.Query(t.Context(), db, src, prehasher, queryBuilder, scanRows)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("query error", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		src := []testItem{{ID: "1", Name: "Alice"}}
		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{err: assert.AnError}}}, len(queries))
		}

		_, err := pgxsm.Query(t.Context(), db, src, prehasher, queryBuilder, scanRows)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("scanRows error", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		src := []testItem{{ID: "1", Name: "Alice"}}

		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Next().Return(true).Once()
		rows.EXPECT().Scan(mock.Anything).Return(nil).Once()
		rows.EXPECT().Close().Return().Once()

		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{rows: rows}}}, len(queries))
		}

		_, err := pgxsm.Query(t.Context(), db, src, prehasher, queryBuilder, func(rows pgx.Rows) (string, error) {
			var id string
			_ = rows.Scan(&id)
			return "", assert.AnError
		})
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("rows iteration error", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		src := []testItem{{ID: "1", Name: "Alice"}}

		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Next().Return(false).Once()
		rows.EXPECT().Close().Return().Once()
		rows.EXPECT().Err().Return(assert.AnError).Once()

		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{rows: rows}}}, len(queries))
		}

		_, err := pgxsm.Query(t.Context(), db, src, prehasher, queryBuilder, scanRows)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("context canceled", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		src := []testItem{{ID: "1", Name: "Alice"}}

		_, err := pgxsm.Query(ctx, db, src, prehasher, queryBuilder, scanRows)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("src nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		results, err := pgxsm.Query[testItem, string](t.Context(), db, nil, prehasher, queryBuilder, scanRows)
		require.NoError(t, err)
		require.Empty(t, results)
	})

	t.Run("prehasher nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		_, err := pgxsm.Query(t.Context(), db, []testItem{}, nil, queryBuilder, scanRows)
		require.Error(t, err)
	})

	t.Run("query nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		_, err := pgxsm.Query(t.Context(), db, []testItem{}, prehasher, nil, scanRows)
		require.Error(t, err)
	})

	t.Run("scanRows nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		_, err := pgxsm.Query[testItem, string](t.Context(), db, []testItem{}, prehasher, queryBuilder, nil)
		require.Error(t, err)
	})

	t.Run("nil runner", func(t *testing.T) {
		t.Parallel()

		_, err := pgxsm.Query(t.Context(), nil, []testItem{}, prehasher, queryBuilder, scanRows)
		require.Error(t, err)
	})
}
