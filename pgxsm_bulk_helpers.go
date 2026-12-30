package pgxsm

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// groupRowsByShard маршрутизирует элементы по шардам через rendezvous-роутер.
func groupRowsByShard[T any](
	db BatchRunner,
	rows []T,
	prehasher func(T) []byte,
) (map[ShardID][]T, error) {
	groups := make(map[ShardID][]T)
	for _, row := range rows {
		shardID, err := db.ShardForKey(prehasher(row))
		if err != nil {
			return nil, fmt.Errorf("routing error for shard key: %w", err)
		}
		groups[shardID] = append(groups[shardID], row)
	}
	return groups, nil
}

// scanQueryRows читает строки результата и отличает ошибку scanRows от
// ошибки итерации, чтобы вызывающий код сохранил исходную диагностику.
func scanQueryRows[R any](
	rows pgx.Rows,
	scanRows func(pgx.Rows) (R, error),
	out *[]R,
) (bool, error) {
	for rows.Next() {
		res, err := scanRows(rows)
		if err != nil {
			rows.Close()
			return true, err
		}
		*out = append(*out, res)
	}
	rows.Close()
	return false, rows.Err()
}

// runExecBatch выполняет батч Exec на одном шарде.
func runExecBatch[T any](
	ctx context.Context,
	db BatchRunner,
	shard ShardID,
	rows []T,
	query func(T) (sql string, args []any),
) ([]pgconn.CommandTag, error) {
	var tags []pgconn.CommandTag

	err := db.RunBatch(ctx, shard,
		func(batch *pgx.Batch) {
			for _, row := range rows {
				sql, args := query(row)
				batch.Queue(sql, args...)
			}
		},
		func(br pgx.BatchResults, batchLen int) error {
			tags = make([]pgconn.CommandTag, 0, batchLen)
			for i := range batchLen {
				if err := ctx.Err(); err != nil {
					return err
				}
				tag, err := br.Exec()
				if err != nil {
					return fmt.Errorf("query %d: %w", i, err)
				}
				tags = append(tags, tag)
			}
			return nil
		},
	)
	if err != nil {
		return tags, err
	}
	return tags, nil
}

// runQueryBatch выполняет батч Query на одном шарде.
func runQueryBatch[T, R any](
	ctx context.Context,
	db BatchRunner,
	shard ShardID,
	rows []T,
	query func(T) (sql string, args []any),
	scanRows func(pgx.Rows) (R, error),
) ([]R, error) {
	var shardResult []R

	err := db.RunBatch(ctx, shard,
		func(batch *pgx.Batch) {
			for _, row := range rows {
				sql, args := query(row)
				batch.Queue(sql, args...)
			}
		},
		func(br pgx.BatchResults, batchLen int) error {
			shardResult = shardResult[:0]
			for i := range batchLen {
				if err := ctx.Err(); err != nil {
					return err
				}
				rows, err := br.Query()
				if err != nil {
					return fmt.Errorf("query %d: %w", i, err)
				}
				scanFailed, err := scanQueryRows(rows, scanRows, &shardResult)
				if scanFailed {
					return fmt.Errorf("scanRows on query %d: %w", i, err)
				}
				if err != nil {
					return fmt.Errorf("rows iteration error on query %d: %w", i, err)
				}
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return shardResult, nil
}

// runForEachRowBatch выполняет ForEachRow-запрос на одном шарде.
func runForEachRowBatch[R any](
	ctx context.Context,
	db BatchRunner,
	shard ShardID,
	scanRows func(pgx.Rows) (R, error),
	sql string,
	args []any,
) ([]R, error) {
	var shardResult []R

	err := db.RunBatch(ctx, shard,
		func(batch *pgx.Batch) {
			batch.Queue(sql, args...)
		},
		func(br pgx.BatchResults, batchLen int) error {
			shardResult = shardResult[:0]
			for i := range batchLen {
				if err := ctx.Err(); err != nil {
					return err
				}
				rows, err := br.Query()
				if err != nil {
					return fmt.Errorf("shard %s query %d: %w", shard, i, err)
				}
				scanFailed, err := scanQueryRows(rows, scanRows, &shardResult)
				if scanFailed {
					return fmt.Errorf("scan rows error on shard %s query %d: %w", shard, i, err)
				}
				if err != nil {
					return fmt.Errorf("rows iteration error on shard %s query %d: %w", shard, i, err)
				}
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return shardResult, nil
}
