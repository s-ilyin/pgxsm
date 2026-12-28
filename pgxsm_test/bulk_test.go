//go:build pgxsm_integration

package pgxsm_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func testUserPrehash(u testUser) []byte { return u.ID.Prehash() }

func insertUserQuery(u testUser) (string, []any) {
	return insertUserSQL, []any{string(u.ID), u.Name, u.Age}
}

func selectUserNameQuery(u testUser) (string, []any) {
	return `SELECT name FROM users WHERE id = $1`, []any{string(u.ID)}
}

func scanID(rows pgx.Rows) (string, error) {
	var id string
	err := rows.Scan(&id)
	return id, err
}

func scanName(rows pgx.Rows) (string, error) {
	var name string
	err := rows.Scan(&name)
	return name, err
}

func TestExec(t *testing.T) {
	env := newTestEnv(t)

	t.Run("inserts across shards", func(t *testing.T) {
		env.reset(t)

		users := append(
			usersForShard(t, "exec-shard1", shard1ID, 2),
			usersForShard(t, "exec-shard2", shard2ID, 2)...,
		)

		result, err := pgxsm.Exec(t.Context(), env.client, users, testUserPrehash, insertUserQuery)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 4, result.Total)
		require.Equal(t, int64(4), result.RowsAffected)
		require.Len(t, result.BatchResults, 2)
		require.Contains(t, result.BatchResults, shard1ID)
		require.Contains(t, result.BatchResults, shard2ID)
		require.NoError(t, result.BatchResults.Err())
		require.NoError(t, result.Err())

		for _, u := range users {
			owner := shardForKey(t, u.ID)
			require.Equal(t, u, env.mustGetUser(t, owner, u.ID))
			other := shard2ID
			if owner == shard2ID {
				other = shard1ID
			}
			env.assertUserAbsent(t, other, u.ID)
		}
		require.Equal(t, 4, env.totalUsers(t))
	})

	t.Run("empty items", func(t *testing.T) {
		env.reset(t)

		result, err := pgxsm.Exec(t.Context(), env.client, []testUser{}, testUserPrehash, insertUserQuery)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 0, result.Total)
		require.Equal(t, int64(0), result.RowsAffected)
		require.Empty(t, result.BatchResults)
		require.NoError(t, result.Err())
	})

	t.Run("validation errors", func(t *testing.T) {
		env.reset(t)

		_, err := pgxsm.Exec(t.Context(), nil, []testUser{}, testUserPrehash, insertUserQuery)
		require.ErrorContains(t, err, "batch runner is nil")

		_, err = pgxsm.Exec(t.Context(), env.client, []testUser{}, nil, insertUserQuery)
		require.ErrorContains(t, err, "func prehasher is nil")

		_, err = pgxsm.Exec(t.Context(), env.client, []testUser{}, testUserPrehash, nil)
		require.ErrorContains(t, err, "func query is nil")
	})
}

func TestExec_PartialShardError(t *testing.T) {
	for _, batchTx := range []bool{true, false} {
		name := "without_batch_tx"
		if batchTx {
			name = "with_batch_tx"
		}

		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t, pgxsm.WithBatchTx(batchTx))
			env.reset(t)

			// dup уже есть в shard-2: вставка дубликата в батче
			// shard-2 упадёт с unique_violation (23505).
			dup := usersForShard(t, "exec-dup", shard2ID, 1)[0]
			env.insert(t, shard2ID, dup)

			shard1Users := usersForShard(t, "exec-ok-s1", shard1ID, 2)
			goodBefore := usersForShard(t, "exec-good-before", shard2ID, 1)[0]
			goodAfter := usersForShard(t, "exec-good-after", shard2ID, 1)[0]

			items := []testUser{
				shard1Users[0],
				goodBefore,
				dup,
				goodAfter,
				shard1Users[1],
			}

			var queryCalls atomic.Int64
			result, err := pgxsm.Exec(t.Context(), env.client, items,
				testUserPrehash,
				func(u testUser) (string, []any) {
					queryCalls.Add(1)
					return insertUserQuery(u)
				},
			)
			require.Error(t, err)
			require.NotNil(t, result)

			// Библиотека не делает внутренних повторов: query вызван ровно
			// по одному разу на элемент.
			require.Equal(t, int64(len(items)), queryCalls.Load())

			var multi *pgxsm.MultiShardError
			require.ErrorAs(t, err, &multi)
			require.Len(t, multi.Errs, 1)
			require.Equal(t, shard2ID, multi.Errs[0].ShardID)
			require.Equal(t, shard2Name, multi.Errs[0].ShardName)
			require.Equal(t, pgxsm.RoleMaster, multi.Errs[0].Role)
			require.Len(t, multi.Shards(), 1)
			require.Contains(t, multi.Shards(), shard2ID)
			require.Len(t, multi.ShardsByName(), 1)
			require.Contains(t, multi.ShardsByName(), shard2Name)

			require.Equal(t, "23505", pgxsm.SQLState(err))
			require.Equal(t, "23505", pgxsm.SQLState(multi.Shards()[shard2ID]))
			require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
			require.False(t, pgxsm.IsRetryable(err))

			// Успешный shard-1 закоммичен и учтён в результате.
			require.NoError(t, result.BatchResults[shard1ID].Err)
			require.Error(t, result.BatchResults[shard2ID].Err)
			require.Equal(t, pgxsm.RoleMaster, result.BatchResults[shard2ID].Role)
			require.Equal(t, 2, result.Total)
			require.Equal(t, int64(2), result.RowsAffected)
			require.Error(t, result.Err())

			for _, u := range shard1Users {
				require.Equal(t, u, env.mustGetUser(t, shard1ID, u.ID))
				env.assertUserAbsent(t, shard2ID, u.ID)
			}

			// Ошибка в батче откатывает весь батч shard-2: остаётся только
			// заранее вставленный dup. При batchTx=true это явная транзакция
			// pgxsm; при batchTx=false pgx отправляет батч через pipeline, где
			// запросы до Sync выполняются в неявной транзакции.
			env.assertUserAbsent(t, shard2ID, goodBefore.ID)
			env.assertUserAbsent(t, shard2ID, goodAfter.ID)
			require.Equal(t, 1, env.count(t, shard2ID))
		})
	}
}

func TestExec_BothShardsError(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	users := append(
		usersForShard(t, "exec-err-s1", shard1ID, 1),
		usersForShard(t, "exec-err-s2", shard2ID, 1)...,
	)

	result, err := pgxsm.Exec(t.Context(), env.client, users, testUserPrehash,
		func(_ testUser) (string, []any) {
			return `THIS IS INVALID SQL SYNTAX`, nil
		},
	)
	require.Error(t, err)
	require.NotNil(t, result)
	require.Equal(t, 0, result.Total)
	require.Equal(t, int64(0), result.RowsAffected)
	require.Len(t, result.BatchResults, 2)

	var multi *pgxsm.MultiShardError
	require.ErrorAs(t, err, &multi)
	require.Len(t, multi.Errs, 2)
	require.Equal(t, shard1ID, multi.Errs[0].ShardID)
	require.Equal(t, shard1Name, multi.Errs[0].ShardName)
	require.Equal(t, shard2ID, multi.Errs[1].ShardID)
	require.Equal(t, shard2Name, multi.Errs[1].ShardName)
	for _, shardErr := range multi.Errs {
		require.Equal(t, pgxsm.RoleMaster, shardErr.Role)
		require.Equal(t, "42601", pgxsm.SQLState(shardErr))
		require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(shardErr))
	}
	require.Equal(t, "42601", pgxsm.SQLState(err))
	require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
	require.False(t, pgxsm.IsRetryable(err))
	require.Len(t, multi.Shards(), 2)
	require.Len(t, multi.ShardsByName(), 2)
	require.Equal(t, 0, env.totalUsers(t))
}

func TestExec_ContextErrors(t *testing.T) {
	env := newTestEnv(t)

	t.Run("canceled before call", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		users := append(
			usersForShard(t, "exec-cancel-s1", shard1ID, 1),
			usersForShard(t, "exec-cancel-s2", shard2ID, 1)...,
		)
		result, err := pgxsm.Exec(ctx, env.client, users, testUserPrehash, insertUserQuery)
		require.Error(t, err)
		require.NotNil(t, result)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, pgxsm.ErrorKindCanceled, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
		require.Equal(t, 0, env.client.InFlight())
		require.Equal(t, 0, env.totalUsers(t))
	})

	t.Run("deadline exceeded during slow batch", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		users := append(
			usersForShard(t, "exec-slow-s1", shard1ID, 1),
			usersForShard(t, "exec-slow-s2", shard2ID, 1)...,
		)
		result, err := pgxsm.Exec(ctx, env.client, users, testUserPrehash,
			func(_ testUser) (string, []any) {
				return slowExecSQL(1), nil
			},
		)
		require.Error(t, err)
		require.NotNil(t, result)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
		require.Equal(t, 0, result.Total)
		require.Equal(t, int64(0), result.RowsAffected)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("slow shard times out while fast shard commits", func(t *testing.T) {
		env.reset(t)

		fast := usersForShard(t, "exec-fast-partial", shard1ID, 1)[0]
		slow := usersForShard(t, "exec-slow-partial", shard2ID, 1)[0]
		slow.Age = 99

		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()

		result, err := pgxsm.Exec(ctx, env.client, []testUser{fast, slow},
			testUserPrehash,
			func(u testUser) (string, []any) {
				if u.Age == 99 {
					return slowExecSQL(1), nil
				}
				return insertUserQuery(u)
			},
		)
		require.Error(t, err)
		require.NotNil(t, result)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))

		require.NoError(t, result.BatchResults[shard1ID].Err)
		require.Error(t, result.BatchResults[shard2ID].Err)
		require.Equal(t, 1, result.Total)
		require.Equal(t, int64(1), result.RowsAffected)

		require.Equal(t, fast, env.mustGetUser(t, shard1ID, fast.ID))
		env.assertUserAbsent(t, shard2ID, slow.ID)
		require.Equal(t, 1, env.totalUsers(t))

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 1)
		require.Equal(t, shard2ID, multi.Errs[0].ShardID)
		require.ErrorIs(t, multi.Errs[0], context.DeadlineExceeded)
		require.Equal(t, 0, env.client.InFlight())
	})
}

func TestQuery(t *testing.T) {
	env := newTestEnv(t)

	t.Run("insert returning", func(t *testing.T) {
		env.reset(t)

		users := append(
			usersForShard(t, "query-insert-s1", shard1ID, 2),
			usersForShard(t, "query-insert-s2", shard2ID, 2)...,
		)

		ids, err := pgxsm.Query(t.Context(), env.client, users,
			testUserPrehash,
			func(u testUser) (string, []any) {
				return `INSERT INTO users (id, name, age) VALUES ($1, $2, $3) RETURNING id`,
					[]any{string(u.ID), u.Name, u.Age}
			},
			scanID,
		)
		require.NoError(t, err)

		wantIDs := make([]string, len(users))
		for i, u := range users {
			wantIDs[i] = string(u.ID)
		}
		require.ElementsMatch(t, wantIDs, ids)
		require.Equal(t, len(users), env.totalUsers(t))
	})

	t.Run("select rows", func(t *testing.T) {
		env.reset(t)

		users := append(
			usersForShard(t, "query-select-s1", shard1ID, 2),
			usersForShard(t, "query-select-s2", shard2ID, 2)...,
		)
		for _, u := range users {
			env.insert(t, shardForKey(t, u.ID), u)
		}

		names, err := pgxsm.Query(t.Context(), env.client, users,
			testUserPrehash, selectUserNameQuery, scanName)
		require.NoError(t, err)

		wantNames := make([]string, len(users))
		for i, u := range users {
			wantNames[i] = u.Name
		}
		require.ElementsMatch(t, wantNames, names)
	})

	t.Run("update returning", func(t *testing.T) {
		env.reset(t)

		users := append(
			usersForShard(t, "query-update-s1", shard1ID, 1),
			usersForShard(t, "query-update-s2", shard2ID, 1)...,
		)
		for _, u := range users {
			env.insert(t, shardForKey(t, u.ID), u)
		}

		ids, err := pgxsm.Query(t.Context(), env.client, users,
			testUserPrehash,
			func(u testUser) (string, []any) {
				return `UPDATE users SET age = age + 1 WHERE id = $1 RETURNING id`,
					[]any{string(u.ID)}
			},
			scanID,
		)
		require.NoError(t, err)

		for _, u := range users {
			require.Contains(t, ids, string(u.ID))
			got := env.mustGetUser(t, shardForKey(t, u.ID), u.ID)
			require.Equal(t, u.Age+1, got.Age)
		}
	})

	t.Run("empty source", func(t *testing.T) {
		env.reset(t)

		result, err := pgxsm.Query(t.Context(), env.client, []testUser{},
			testUserPrehash, selectUserNameQuery, scanName)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("validation errors", func(t *testing.T) {
		env.reset(t)

		_, err := pgxsm.Query(t.Context(), nil, []testUser{}, testUserPrehash, selectUserNameQuery, scanName)
		require.ErrorContains(t, err, "batch runner is nil")

		_, err = pgxsm.Query[testUser, string](t.Context(), env.client, []testUser{}, testUserPrehash, selectUserNameQuery, nil)
		require.ErrorContains(t, err, "func scanRows is nil")

		_, err = pgxsm.Query(t.Context(), env.client, []testUser{}, testUserPrehash, nil, scanName)
		require.ErrorContains(t, err, "func query is nil")

		_, err = pgxsm.Query(t.Context(), env.client, []testUser{}, nil, selectUserNameQuery, scanName)
		require.ErrorContains(t, err, "func prehasher is nil")
	})
}

func TestQuery_PartialShardError(t *testing.T) {
	for _, batchTx := range []bool{true, false} {
		name := "without_batch_tx"
		if batchTx {
			name = "with_batch_tx"
		}

		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t, pgxsm.WithBatchTx(batchTx))
			env.reset(t)

			shard1Users := usersForShard(t, "query-err-s1", shard1ID, 2)
			shard2Users := usersForShard(t, "query-err-s2", shard2ID, 2)
			env.insert(t, shard1ID, shard1Users...)

			items := append(append([]testUser{}, shard1Users...), shard2Users...)
			failIDs := make(map[testKey]bool, len(shard2Users))
			for _, u := range shard2Users {
				failIDs[u.ID] = true
			}

			var queryCalls atomic.Int64
			result, err := pgxsm.Query(t.Context(), env.client, items,
				testUserPrehash,
				func(u testUser) (string, []any) {
					queryCalls.Add(1)
					if failIDs[u.ID] {
						return `THIS IS INVALID SQL SYNTAX !!!`, nil
					}
					return selectUserNameQuery(u)
				},
				scanName,
			)
			require.Error(t, err)
			require.Nil(t, result, "при ошибке хотя бы одного шарда Query возвращает nil")

			// Внутренних ретраев нет: query вызван ровно по разу на элемент.
			require.Equal(t, int64(len(items)), queryCalls.Load())

			var multi *pgxsm.MultiShardError
			require.ErrorAs(t, err, &multi)
			require.Len(t, multi.Errs, 1)
			require.Equal(t, shard2ID, multi.Errs[0].ShardID)
			require.Equal(t, shard2Name, multi.Errs[0].ShardName)
			require.Equal(t, pgxsm.RoleMaster, multi.Errs[0].Role)

			require.Equal(t, "42601", pgxsm.SQLState(err))
			require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
			require.False(t, pgxsm.IsRetryable(err))
		})
	}
}

func TestQuery_ScanAndBothShardErrors(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	users := append(
		usersForShard(t, "query-scan-s1", shard1ID, 2),
		usersForShard(t, "query-scan-s2", shard2ID, 2)...,
	)
	for _, u := range users {
		env.insert(t, shardForKey(t, u.ID), u)
	}
	failKey := users[len(users)-1].ID // последний элемент точно из shard-2

	t.Run("scanRows error", func(t *testing.T) {
		values, err := pgxsm.Query(t.Context(), env.client, users,
			testUserPrehash, selectUserNameQuery,
			func(rows pgx.Rows) (string, error) {
				name, err := scanName(rows)
				if err != nil {
					return "", err
				}
				if name == "name-"+string(failKey) {
					return "", errTestScan
				}
				return name, nil
			},
		)
		require.Error(t, err)
		require.Nil(t, values)
		require.ErrorIs(t, err, errTestScan)

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 1)
		require.Equal(t, shard2ID, multi.Errs[0].ShardID)
	})

	t.Run("both shards fail", func(t *testing.T) {
		values, err := pgxsm.Query(t.Context(), env.client, users,
			testUserPrehash,
			func(_ testUser) (string, []any) {
				return `THIS IS INVALID SQL`, nil
			},
			scanName,
		)
		require.Error(t, err)
		require.Nil(t, values)

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 2)
		require.Equal(t, shard1ID, multi.Errs[0].ShardID)
		require.Equal(t, shard2ID, multi.Errs[1].ShardID)
		require.Equal(t, "42601", pgxsm.SQLState(err))
	})
}

func TestQuery_ContextErrors(t *testing.T) {
	env := newTestEnv(t)

	t.Run("deadline exceeded during slow query", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		users := append(
			usersForShard(t, "query-slow-s1", shard1ID, 1),
			usersForShard(t, "query-slow-s2", shard2ID, 1)...,
		)
		values, err := pgxsm.Query(ctx, env.client, users, testUserPrehash,
			func(_ testUser) (string, []any) {
				return slowSQL(1), nil
			},
			scanID,
		)
		require.Error(t, err)
		require.Nil(t, values)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("slow shard times out while fast shard updates", func(t *testing.T) {
		env.reset(t)

		fast := usersForShard(t, "query-fast-partial", shard1ID, 1)[0]
		slow := usersForShard(t, "query-slow-partial", shard2ID, 1)[0]
		slow.Age = 99
		env.insert(t, shard1ID, fast)
		env.insert(t, shard2ID, slow)

		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()

		values, err := pgxsm.Query(ctx, env.client, []testUser{fast, slow},
			testUserPrehash,
			func(u testUser) (string, []any) {
				if u.Age == 99 {
					return slowSQL(1), nil
				}
				return `UPDATE users SET age = age + 1 WHERE id = $1 RETURNING id`,
					[]any{string(u.ID)}
			},
			scanID,
		)
		require.Error(t, err)
		require.Nil(t, values)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 1)
		require.Equal(t, shard2ID, multi.Errs[0].ShardID)

		// Быстрый шард успел обновить строку, медленный — нет.
		require.Equal(t, fast.Age+1, env.mustGetUser(t, shard1ID, fast.ID).Age)
		require.Equal(t, slow.Age, env.mustGetUser(t, shard2ID, slow.ID).Age)
		require.Equal(t, 0, env.client.InFlight())
	})
}

func TestForEachRow(t *testing.T) {
	env := newTestEnv(t)

	t.Run("all rows", func(t *testing.T) {
		env.reset(t)

		var all []testUser
		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			users := usersForShard(t, "foreach-all", shard, 2)
			env.insert(t, shard, users...)
			all = append(all, users...)
		}

		ids, err := pgxsm.ForEachRow(t.Context(), env.client, scanID,
			`SELECT id FROM users ORDER BY id`)
		require.NoError(t, err)

		want := make([]string, len(all))
		for i, u := range all {
			want[i] = string(u.ID)
		}
		require.ElementsMatch(t, want, ids)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("filter", func(t *testing.T) {
		env.reset(t)

		var want []string
		var all []testUser
		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			users := usersForShard(t, "foreach-filter", shard, 2)
			for i := range users {
				users[i].Age = 10 + i*30
			}
			env.insert(t, shard, users...)
			all = append(all, users...)
		}
		for _, u := range all {
			if u.Age > 30 {
				want = append(want, string(u.ID))
			}
		}

		ids, err := pgxsm.ForEachRow(t.Context(), env.client, scanID,
			`SELECT id FROM users WHERE age > $1`, 30)
		require.NoError(t, err)
		require.ElementsMatch(t, want, ids)
	})

	t.Run("empty tables", func(t *testing.T) {
		env.reset(t)

		ids, err := pgxsm.ForEachRow(t.Context(), env.client, scanID,
			`SELECT id FROM users`)
		require.NoError(t, err)
		require.Empty(t, ids)
	})

	t.Run("validation errors", func(t *testing.T) {
		env.reset(t)

		_, err := pgxsm.ForEachRow(t.Context(), nil, scanID, `SELECT 1`)
		require.ErrorContains(t, err, "batch runner is nil")

		_, err = pgxsm.ForEachRow[string](t.Context(), env.client, nil, `SELECT 1`)
		require.ErrorContains(t, err, "func scanRows is nil")
	})

	t.Run("scan handler error", func(t *testing.T) {
		env.reset(t)

		var all []testUser
		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			users := usersForShard(t, "foreach-scan-err", shard, 2)
			env.insert(t, shard, users...)
			all = append(all, users...)
		}
		failID := usersForShard(t, "foreach-scan-err-fail", shard2ID, 1)[0].ID
		env.insert(t, shard2ID, testUser{ID: failID, Name: "fail", Age: 50})

		ids, err := pgxsm.ForEachRow(t.Context(), env.client,
			func(rows pgx.Rows) (string, error) {
				id, err := scanID(rows)
				if err != nil {
					return "", err
				}
				if id == string(failID) {
					return "", errTestScan
				}
				return id, nil
			},
			`SELECT id FROM users ORDER BY id`,
		)
		require.Error(t, err)
		require.Nil(t, ids)
		require.ErrorIs(t, err, errTestScan)

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 1)
		require.Equal(t, shard2ID, multi.Errs[0].ShardID)
		require.Contains(t, multi.Errs[0].Error(), "scan rows error on shard 1")
		require.Len(t, all, 4)
	})

	t.Run("partial shard error", func(t *testing.T) {
		env.reset(t)

		// Ошибка возникает только на шарде, где есть строки: деление на ноль
		// вычисляется для каждой строки. На пустом shard-1 запрос успешен.
		u := usersForShard(t, "foreach-div-zero", shard2ID, 1)[0]
		env.insert(t, shard2ID, u)

		ids, err := pgxsm.ForEachRow(t.Context(), env.client, scanID,
			`SELECT 100 / (age - age) FROM users`)
		require.Error(t, err)
		require.Nil(t, ids)

		var multi *pgxsm.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 1)
		require.Equal(t, shard2ID, multi.Errs[0].ShardID)
		require.Equal(t, "22012", pgxsm.SQLState(err))
		require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))

		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, "22012", pgErr.Code)
	})

	t.Run("deadline exceeded during slow query", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		ids, err := pgxsm.ForEachRow(ctx, env.client, scanID, slowSQL(1))
		require.Error(t, err)
		require.Nil(t, ids)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
		require.Equal(t, 0, env.client.InFlight())
	})
}
