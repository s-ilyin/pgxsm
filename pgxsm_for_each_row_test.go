package pgxsm_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxsm"
	"github.com/s-ilyin/pgxsm/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestForEachRow(t *testing.T) {
	t.Parallel()

	scanRows := func(rows pgx.Rows) (string, error) {
		var id string
		err := rows.Scan(&id)
		return id, err
	}

	t.Run("success with multiple shards runs one query per shard", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1", "shard-2")
		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			require.Len(t, queries, 1)
			require.Equal(t, `SELECT id FROM users WHERE name = $1`, queries[0].SQL)
			require.Equal(t, []any{"Alice"}, queries[0].Args)
			results := []*fakeQueryResult{{rows: newTestRows(t, 1)}}
			return consume(&fakeBatchResults{results: results}, len(queries))
		}

		results, err := pgxsm.ForEachRow(t.Context(), db, scanRows,
			`SELECT id FROM users WHERE name = $1`, "Alice")
		require.NoError(t, err)
		require.Len(t, results, 2)

		recorded := db.recorded()
		require.Len(t, recorded[0], 1)
		require.Len(t, recorded[0][0], 1)
		require.Len(t, recorded[1], 1)
		require.Len(t, recorded[1][0], 1)
	})

	t.Run("uses BatchRunner.RunBatch so tx policy is applied", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1", "shard-2")
		var called atomic.Int32
		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			called.Add(1)
			results := make([]*fakeQueryResult, len(queries))
			for i := range results {
				results[i] = &fakeQueryResult{rows: newTestRows(t, 0)}
			}
			return consume(&fakeBatchResults{results: results}, len(queries))
		}

		_, err := pgxsm.ForEachRow(t.Context(), db, scanRows, `UPDATE users SET x = 1 RETURNING id`)
		require.NoError(t, err)
		require.Equal(t, int32(2), called.Load())
	})

	t.Run("no shards", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		db.shards = nil

		_, err := pgxsm.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM users`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "no shards found")
	})

	t.Run("error RunBatch fails", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		db.run = func(context.Context, pgxsm.ShardID, []queuedQuery, func(pgx.BatchResults, int) error) error {
			return assert.AnError
		}

		_, err := pgxsm.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM users`)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("error batch result Query fails", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{err: assert.AnError}}}, len(queries))
		}

		_, err := pgxsm.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM users`)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("error scanRows fails", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		rowsMock := mocks.NewPgxRowsMock(t)
		rowsMock.EXPECT().Next().Return(true).Once()
		rowsMock.EXPECT().Close().Return().Once()

		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{rows: rowsMock}}}, len(queries))
		}

		_, err := pgxsm.ForEachRow(t.Context(), db, func(rows pgx.Rows) (string, error) {
			return "", assert.AnError
		}, `SELECT id FROM users`)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("error rows.Err after iteration", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		rowsMock := mocks.NewPgxRowsMock(t)
		rowsMock.EXPECT().Next().Return(false).Once()
		rowsMock.EXPECT().Close().Return().Once()
		rowsMock.EXPECT().Err().Return(assert.AnError).Once()

		db.run = func(_ context.Context, _ pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{rows: rowsMock}}}, len(queries))
		}

		_, err := pgxsm.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM users`)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("scanRows nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")

		_, err := pgxsm.ForEachRow[string](t.Context(), db, nil, `SELECT id FROM users`)
		require.Error(t, err)
	})

	t.Run("nil runner", func(t *testing.T) {
		t.Parallel()

		_, err := pgxsm.ForEachRow[string](t.Context(), nil, scanRows, `SELECT id FROM users`)
		require.Error(t, err)
	})

	t.Run("context cancelled", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(t, "shard-1")
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := pgxsm.ForEachRow(ctx, db, scanRows, `SELECT id FROM users`)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
	})
}

var _ = mock.Anything
