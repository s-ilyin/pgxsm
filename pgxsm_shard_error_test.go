package pgxsm_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

type shardErrorTestItem struct {
	ID string
}

// newTwoShardTestRunner возвращает fakeRunner, в котором два элемента
// гарантированно попадают в разные шарды (ID 0 и ID 1).
func newTwoShardTestRunner(
	t *testing.T,
) (
	*fakeRunner,
	[]shardErrorTestItem,
	func(shardErrorTestItem) []byte,
	func(shardErrorTestItem) (string, []any),
) {
	t.Helper()

	db := newFakeRunner(t, "shard-1", "shard-2")
	k1, k2 := db.twoKeysForDifferentShards(t)
	items := []shardErrorTestItem{{ID: k1}, {ID: k2}}
	prehasher := func(item shardErrorTestItem) []byte { return []byte(item.ID) }
	query := func(_ shardErrorTestItem) (string, []any) {
		return `SELECT 1`, nil
	}
	return db, items, prehasher, query
}

func TestShardError(t *testing.T) {
	t.Parallel()

	root := errors.New("boom")
	err := &pgxsm.ShardError{ShardID: 1, ShardName: "shard-1", Err: root}

	require.Equal(t, "shard shard-1: boom", err.Error())
	require.ErrorIs(t, err, root)

	wrapped := fmt.Errorf("operation: %w", err)
	var shardErr *pgxsm.ShardError
	require.ErrorAs(t, wrapped, &shardErr)
	require.Same(t, err, shardErr)
	require.Equal(t, "shard-1", shardErr.ShardName)
	require.Equal(t, pgxsm.ShardID(1), shardErr.ShardID)
	require.ErrorIs(t, shardErr, root)

	// Nil-безопасность и ошибка без имени/ID шарда.
	var nilShard *pgxsm.ShardError
	require.Equal(t, "<nil>", nilShard.Error())
	require.NoError(t, nilShard.Unwrap())
	require.Equal(t, "boom", (&pgxsm.ShardError{Err: root}).Error())
	// Пустое имя, но ненулевой ID — в тексте используется ID.
	require.Equal(t, "shard 5: boom", (&pgxsm.ShardError{ShardID: 5, Err: root}).Error())
}

func TestMultiShardError(t *testing.T) {
	t.Parallel()

	err1 := errors.New("serialization")
	err2 := errors.New("duplicate")
	multi := &pgxsm.MultiShardError{Errs: []*pgxsm.ShardError{
		{ShardID: 1, ShardName: "shard-2", Err: err2},
		{ShardID: 0, ShardName: "shard-1", Err: err1},
		nil,
		{ShardID: 2, ShardName: "shard-3"},
	}}

	// Ошибки должны выводиться в порядке ID шардов независимо от порядка в Errs.
	require.Equal(t, "shard shard-1: serialization\nshard shard-2: duplicate", multi.Error())
	require.ErrorIs(t, multi, err1)
	require.ErrorIs(t, multi, err2)

	wrapped := fmt.Errorf("exec: %w", multi)
	var got *pgxsm.MultiShardError
	require.ErrorAs(t, wrapped, &got)
	require.Same(t, multi, got)

	var shardErr *pgxsm.ShardError
	require.ErrorAs(t, wrapped, &shardErr)
	require.Equal(t, "shard-1", shardErr.ShardName)

	shards := multi.Shards()
	require.Equal(t, map[pgxsm.ShardID]error{0: err1, 1: err2}, shards)
	require.Equal(t, map[string]error{"shard-1": err1, "shard-2": err2}, multi.ShardsByName())

	// Shards возвращает копию: изменение map не должно влиять на ошибку.
	shards[0] = errors.New("mutated")
	require.ErrorIs(t, multi.Shards()[0], err1)

	unwrapped := multi.Unwrap()
	require.Len(t, unwrapped, 2)
	require.ErrorIs(t, unwrapped[0], err1)
	require.ErrorIs(t, unwrapped[1], err2)

	// Пустая и nil-ошибка не паникуют и не возвращают ошибок.
	var nilMulti *pgxsm.MultiShardError
	require.Equal(t, "<nil>", nilMulti.Error())
	require.Nil(t, nilMulti.Unwrap())
	require.Nil(t, nilMulti.Shards())
	require.Nil(t, nilMulti.ShardsByName())

	empty := &pgxsm.MultiShardError{}
	require.Empty(t, empty.Error())
	require.Nil(t, empty.Unwrap())
	require.Empty(t, empty.Shards())
	require.Empty(t, empty.ShardsByName())
}

func TestClassifyError_MultiShardError(t *testing.T) {
	t.Parallel()

	retryable := &pgconn.PgError{Code: "40001", Message: "serialization"}
	deadlock := &pgconn.PgError{Code: "40P01", Message: "deadlock"}
	permanent := &pgconn.PgError{Code: "23505", Message: "duplicate"}
	ambiguous := &pgconn.PgError{Code: "40003", Message: "unknown completion"}

	allRetryable := &pgxsm.MultiShardError{Errs: []*pgxsm.ShardError{
		{ShardID: 0, ShardName: "shard-1", Err: retryable},
		{ShardID: 1, ShardName: "shard-2", Err: deadlock},
	}}
	require.Equal(t, pgxsm.ErrorKindRetryable, pgxsm.ClassifyError(allRetryable))
	require.True(t, pgxsm.IsRetryable(allRetryable))
	require.Equal(t, "40001", pgxsm.SQLState(allRetryable))

	mixed := &pgxsm.MultiShardError{Errs: []*pgxsm.ShardError{
		{ShardID: 0, ShardName: "shard-1", Err: retryable},
		{ShardID: 1, ShardName: "shard-2", Err: permanent},
		{ShardID: 2, ShardName: "shard-3", Err: ambiguous},
	}}
	require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(mixed))
	require.False(t, pgxsm.IsRetryable(mixed))

	// Пошардовый разбор позволяет принять решение по каждому шарду отдельно.
	shards := mixed.Shards()
	require.True(t, pgxsm.IsRetryable(shards[0]))
	require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(shards[1]))
	require.Equal(t, pgxsm.ErrorKindAmbiguous, pgxsm.ClassifyError(shards[2]))
}

func TestBatchResults_ErrMultiShard(t *testing.T) {
	t.Parallel()

	err1 := errors.New("shard one")
	err2 := errors.New("shard two")
	br := pgxsm.BatchResults{
		1: {ShardName: "shard-2", Err: err2},
		0: {ShardName: "shard-1", Err: err1},
		2: {ShardName: "shard-3"},
	}

	err := br.Err()
	require.Error(t, err)

	var multi *pgxsm.MultiShardError
	require.ErrorAs(t, err, &multi)
	require.Equal(t, map[pgxsm.ShardID]error{
		0: err1,
		1: err2,
	}, multi.Shards())
	require.Equal(t, "shard shard-1: shard one\nshard shard-2: shard two", err.Error())
	require.ErrorIs(t, err, err1)
	require.ErrorIs(t, err, err2)

	require.NoError(t, pgxsm.BatchResults{}.Err())
	require.NoError(t, pgxsm.BatchResults{0: {ShardName: "shard-1"}}.Err())
}

func TestExec_MultiShardError(t *testing.T) {
	t.Parallel()

	t.Run("mixed retryable and permanent", func(t *testing.T) {
		t.Parallel()

		db, items, prehasher, query := newTwoShardTestRunner(t)
		retryErr := &pgconn.PgError{Code: "40001", Message: "serialization"}
		permErr := &pgconn.PgError{Code: "23505", Message: "duplicate"}

		db.run = func(
			_ context.Context,
			shard pgxsm.ShardID,
			_ []queuedQuery,
			_ func(pgx.BatchResults, int) error,
		) error {
			if shard == 0 {
				return retryErr
			}
			return permErr
		}

		result, err := pgxsm.Exec(t.Context(), db, items, prehasher, query)
		require.Error(t, err)
		require.NotNil(t, result)
		require.Equal(t, 0, result.Total)
		require.Equal(t, int64(0), result.RowsAffected)

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Equal(t, map[pgxsm.ShardID]error{
			0: retryErr,
			1: permErr,
		}, multi.Shards())
		require.ErrorIs(t, err, retryErr)
		require.ErrorIs(t, err, permErr)
		require.ErrorIs(t, result.BatchResults[0].Err, retryErr)
		require.ErrorIs(t, result.BatchResults[1].Err, permErr)

		// Верхнеуровневый вердикт консервативен: один permanent-шард
		// делает всю ошибку permanent, но пошардовый retry остаётся возможным.
		require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
		require.Equal(t, "40001", pgxsm.SQLState(err))

		var retryableShards []pgxsm.ShardID
		for shard, shardErr := range multi.Shards() {
			if pgxsm.IsRetryable(shardErr) {
				retryableShards = append(retryableShards, shard)
			}
		}
		require.Equal(t, []pgxsm.ShardID{0}, retryableShards)

		require.Contains(t, err.Error(), "shard shard-1:")
		require.Contains(t, err.Error(), "shard shard-2:")
		require.Less(t, strings.Index(err.Error(), "shard-1"), strings.Index(err.Error(), "shard-2"))
	})

	t.Run("all shards retryable", func(t *testing.T) {
		t.Parallel()

		db, items, prehasher, query := newTwoShardTestRunner(t)
		db.run = func(
			_ context.Context,
			shard pgxsm.ShardID,
			_ []queuedQuery,
			_ func(pgx.BatchResults, int) error,
		) error {
			if shard == 0 {
				return &pgconn.PgError{Code: "40001"}
			}
			return &pgconn.PgError{Code: "40P01"}
		}

		result, err := pgxsm.Exec(t.Context(), db, items, prehasher, query)
		require.Error(t, err)
		require.NotNil(t, result)
		require.Equal(t, pgxsm.ErrorKindRetryable, pgxsm.ClassifyError(err))
		require.True(t, pgxsm.IsRetryable(err))
	})
}

func TestQuery_MultiShardError(t *testing.T) {
	t.Parallel()

	db, items, prehasher, query := newTwoShardTestRunner(t)
	retryErr := &pgconn.PgError{Code: "40P01", Message: "deadlock"}
	permErr := &pgconn.PgError{Code: "23505", Message: "duplicate"}

	db.run = func(
		_ context.Context,
		shard pgxsm.ShardID,
		_ []queuedQuery,
		_ func(pgx.BatchResults, int) error,
	) error {
		if shard == 0 {
			return retryErr
		}
		return permErr
	}

	scanRows := func(pgx.Rows) (string, error) { return "", nil }
	got, err := pgxsm.Query(t.Context(), db, items, prehasher, query, scanRows)
	require.Nil(t, got)
	require.Error(t, err)

	var multi *pgxsm.MultiShardError
	require.ErrorAs(t, err, &multi)
	shards := multi.Shards()
	require.Len(t, shards, 2)
	require.ErrorIs(t, shards[0], retryErr)
	require.ErrorIs(t, shards[1], permErr)
	require.True(t, pgxsm.IsRetryable(shards[0]))
	require.False(t, pgxsm.IsRetryable(shards[1]))

	require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
	require.False(t, pgxsm.IsRetryable(err))
	require.Contains(t, err.Error(), "shard shard-1:")
	require.Contains(t, err.Error(), "shard shard-2:")
	require.Less(t, strings.Index(err.Error(), "shard-1"), strings.Index(err.Error(), "shard-2"))
}

func TestForEachRow_MultiShardError(t *testing.T) {
	t.Parallel()

	db := newFakeRunner(t, "shard-1", "shard-2")
	err1 := errors.New("shard-1 failed")
	err2 := &pgconn.PgError{Code: "40001", Message: "serialization"}

	db.run = func(
		_ context.Context,
		shard pgxsm.ShardID,
		_ []queuedQuery,
		_ func(pgx.BatchResults, int) error,
	) error {
		if shard == 0 {
			return err1
		}
		return err2
	}

	scanRows := func(pgx.Rows) (string, error) { return "", nil }
	got, err := pgxsm.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM users`)
	require.Nil(t, got)
	require.Error(t, err)

	var multi *pgxsm.MultiShardError
	require.ErrorAs(t, err, &multi)
	require.Equal(t, map[pgxsm.ShardID]error{
		0: err1,
		1: err2,
	}, multi.Shards())
	require.True(t, pgxsm.IsRetryable(multi.Shards()[1]))
	require.Equal(t, pgxsm.ErrorKindUnknown, pgxsm.ClassifyError(err))
	require.False(t, pgxsm.IsRetryable(err))
}
