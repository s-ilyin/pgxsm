package pgxsm_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/s-ilyin/pgxsm/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestWrapTx(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	client := pgxsm.NewTestClient(pgxsm.Config{}, nil)

	t.Run("Exec", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			Exec(ctx, `SELECT * FROM users WHERE id = $1`, []any{"123"}).
			Return(pgconn.NewCommandTag("UPDATE 1"), nil)

		w := pgxsm.NewWrapTxForTest(mockTx, 0, "shard-1", client)
		tag, err := w.Exec(ctx, `SELECT * FROM users WHERE id = $1`, "123")
		require.NoError(t, err)
		require.Equal(t, "UPDATE 1", tag.String())
	})

	t.Run("Query", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockRows := mocks.NewPgxRowsMock(t)
		mockRows.EXPECT().Close().Return().Once()
		mockTx.EXPECT().
			Query(ctx, `SELECT * FROM users WHERE id = $1`, []any{"123"}).
			Return(mockRows, nil)

		w := pgxsm.NewWrapTxForTest(mockTx, 0, "shard-1", client)
		rows, err := w.Query(ctx, `SELECT * FROM users WHERE id = $1`, "123")
		require.NoError(t, err)
		require.NotNil(t, rows)
		rows.Close()
	})

	t.Run("QueryRow", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockRow := mocks.NewPgxRowMock(t)
		mockTx.EXPECT().
			QueryRow(ctx, `SELECT name FROM users WHERE id = $1`, []any{"123"}).
			Return(mockRow)

		mockRow.EXPECT().
			Scan(mock.Anything).
			Return(nil)

		w := pgxsm.NewWrapTxForTest(mockTx, 0, "shard-1", client)
		row := w.QueryRow(ctx, `SELECT name FROM users WHERE id = $1`, "123")
		require.NotNil(t, row)

		var id string
		err := row.Scan(&id)
		require.NoError(t, err)
	})

	t.Run("Commit", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			Commit(mock.Anything).
			Return(nil)

		w := pgxsm.NewWrapTxForTest(mockTx, 0, "shard-1", client)
		err := w.Commit(ctx)
		require.NoError(t, err)
	})

	t.Run("Rollback", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			Rollback(mock.Anything).
			Return(nil)

		w := pgxsm.NewWrapTxForTest(mockTx, 0, "shard-1", client)
		err := w.Rollback(ctx)
		require.NoError(t, err)
	})
}

func TestWrapTx_ShardMetadata(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	client := pgxsm.NewTestClient(pgxsm.Config{}, nil)

	t.Run("SendBatch does not mutate input batch", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		br := mocks.NewPgxBatchResultsMock(t)
		mockTx.EXPECT().
			SendBatch(ctx, mock.MatchedBy(func(b *pgx.Batch) bool {
				return b.Len() == 1 && b.QueuedQueries[0].SQL == `SELECT * FROM users`
			})).
			Return(br)

		batch := &pgx.Batch{}
		batch.Queue(`SELECT * FROM users`)

		w := pgxsm.NewWrapTxForTest(mockTx, 0, "shard-1", client)
		got := w.SendBatch(ctx, batch)
		require.Same(t, br, got)
		require.Equal(t, `SELECT * FROM users`, batch.QueuedQueries[0].SQL)
	})

	t.Run("SendBatch nil batch", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		w := pgxsm.NewWrapTxForTest(mockTx, 0, "shard-1", client)
		require.Error(t, w.SendBatch(ctx, nil).Close())
	})

	t.Run("nested Begin returns wrapped tx with same shard", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockSub := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().Begin(ctx).Return(mockSub, nil)

		w := pgxsm.NewWrapTxForTest(mockTx, 2, "shard-3", client)
		sub, err := w.Begin(ctx)
		require.NoError(t, err)
		inner, shardID, shardName, ok := pgxsm.UnwrapTxForTest(sub)
		require.True(t, ok)
		require.Equal(t, pgxsm.ShardID(2), shardID)
		require.Equal(t, "shard-3", shardName)
		require.Same(t, mockSub, inner)
	})

	t.Run("Prepare passes SQL as is", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			Prepare(ctx, "stmt1", `SELECT * FROM users`).
			Return(&pgconn.StatementDescription{Name: "stmt1"}, nil)

		w := pgxsm.NewWrapTxForTest(mockTx, 0, "shard-1", client)
		sd, err := w.Prepare(ctx, "stmt1", `SELECT * FROM users`)
		require.NoError(t, err)
		require.Equal(t, "stmt1", sd.Name)
	})

	t.Run("CopyFrom passes table identifier as is", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			CopyFrom(ctx, mock.MatchedBy(func(id pgx.Identifier) bool {
				return len(id) == 2 && id[0] == "public" && id[1] == "users"
			}), mock.Anything, mock.Anything).
			Return(int64(2), nil)

		w := pgxsm.NewWrapTxForTest(mockTx, 0, "shard-1", client)
		n, err := w.CopyFrom(ctx, pgx.Identifier{"public", "users"}, []string{"id"}, nil)
		require.NoError(t, err)
		require.Equal(t, int64(2), n)
	})
}
