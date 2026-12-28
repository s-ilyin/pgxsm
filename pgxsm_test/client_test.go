//go:build pgxsm_integration

package pgxsm_test

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func TestClient_ResolveID(t *testing.T) {
	env := newTestEnv(t)

	require.Equal(t, []pgxsm.ShardID{shard1ID, shard2ID}, env.client.Shards())
	require.Equal(t, 4, env.client.Concurrency())
	require.Equal(t, pgxsm.RendezvousHashVersion, env.router.Version())

	for _, tc := range []struct {
		id   pgxsm.ShardID
		name string
	}{
		{id: shard1ID, name: shard1Name},
		{id: shard2ID, name: shard2Name},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shard, err := env.client.ResolveID(tc.id)
			require.NoError(t, err)
			require.Equal(t, tc.id, shard.ID())
			require.Equal(t, tc.name, shard.Name())
			require.Equal(t, pgxsm.RoleMaster, shard.Role())

			name, err := env.client.ShardName(tc.id)
			require.NoError(t, err)
			require.Equal(t, tc.name, name)
		})
	}

	t.Run("unknown shard", func(t *testing.T) {
		_, err := env.client.ResolveID(99)
		require.ErrorContains(t, err, "not found")

		_, err = env.client.ShardName(99)
		require.ErrorContains(t, err, "not found")
	})
}

func TestClient_ResolveKey(t *testing.T) {
	env := newTestEnv(t)

	for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
		u := usersForShard(t, "resolve-key", shard, 1)[0]
		t.Run(shard.String(), func(t *testing.T) {
			got, err := env.client.ResolveKey(u.ID)
			require.NoError(t, err)
			require.Equal(t, shard, got.ID())
			require.Equal(t, pgxsm.RoleMaster, got.Role())

			wantName, err := env.client.ShardName(shard)
			require.NoError(t, err)
			require.Equal(t, wantName, got.Name())
		})
	}

	t.Run("matches router", func(t *testing.T) {
		for i := range 50 {
			key := testKey(fmt.Sprintf("resolve-key-%d", i))
			want, err := env.router.ShardForKey(key.Prehash())
			require.NoError(t, err)

			got, err := env.client.ResolveKey(key)
			require.NoError(t, err)
			require.Equal(t, want, got.ID())
		}
	})

	t.Run("nil key", func(t *testing.T) {
		_, err := env.client.ResolveKey(nil)
		require.ErrorContains(t, err, "prehasher key is nil")
	})
}

func TestClient_ShardHandle(t *testing.T) {
	env := newTestEnv(t)

	t.Run("Exec writes to owning shard", func(t *testing.T) {
		env.reset(t)

		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			u := usersForShard(t, "shard-exec", shard, 1)[0]
			s, err := env.client.ResolveID(shard)
			require.NoError(t, err)

			tag, err := s.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())

			require.Equal(t, u, env.mustGetUser(t, shard, u.ID))
			other := shard2ID
			if shard == shard2ID {
				other = shard1ID
			}
			env.assertUserAbsent(t, other, u.ID)
		}
	})

	t.Run("Exec error", func(t *testing.T) {
		env.reset(t)

		s, err := env.client.ResolveID(shard1ID)
		require.NoError(t, err)
		_, err = s.Exec(t.Context(), `THIS IS INVALID SQL`)
		require.Error(t, err)

		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, "42601", pgErr.Code)
		require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
	})

	t.Run("Query returns only own shard rows", func(t *testing.T) {
		env.reset(t)

		s1Users := usersForShard(t, "shard-query-s1", shard1ID, 2)
		s2Users := usersForShard(t, "shard-query-s2", shard2ID, 2)
		env.insert(t, shard1ID, s1Users...)
		env.insert(t, shard2ID, s2Users...)

		s, err := env.client.ResolveID(shard1ID)
		require.NoError(t, err)
		rows, err := s.Query(t.Context(), selectAllUsersSQL)
		require.NoError(t, err)
		require.ElementsMatch(t, s1Users, scanTestUsers(t, rows))

		s2, err := env.client.ResolveID(shard2ID)
		require.NoError(t, err)
		rows2, err := s2.Query(t.Context(), selectUserSQL, string(s2Users[0].ID))
		require.NoError(t, err)
		require.Equal(t, []testUser{s2Users[0]}, scanTestUsers(t, rows2))
	})

	t.Run("Query error", func(t *testing.T) {
		env.reset(t)

		s, err := env.client.ResolveID(shard1ID)
		require.NoError(t, err)
		rows, err := s.Query(t.Context(), `SELECT * FROM missing_table`)
		require.Error(t, err)
		if rows != nil {
			rows.Close()
		}
		require.Equal(t, "42P01", pgxsm.SQLState(err))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("QueryRow", func(t *testing.T) {
		env.reset(t)

		want := usersForShard(t, "shard-query-row", shard2ID, 1)[0]
		env.insert(t, shard2ID, want)

		s, err := env.client.ResolveID(shard2ID)
		require.NoError(t, err)

		var (
			rawID string
			got   testUser
		)
		err = s.QueryRow(t.Context(), selectUserSQL, string(want.ID)).
			Scan(&rawID, &got.Name, &got.Age)
		require.NoError(t, err)
		got.ID = testKey(rawID)
		require.Equal(t, want, got)

		err = s.QueryRow(t.Context(), selectUserSQL, "missing").
			Scan(&rawID, &got.Name, &got.Age)
		require.ErrorIs(t, err, pgx.ErrNoRows)
		require.Equal(t, 0, env.client.InFlight())

		err = s.QueryRow(t.Context(), `THIS IS INVALID SQL`).Scan(&rawID)
		require.Error(t, err)
		require.Equal(t, "42601", pgxsm.SQLState(err))
	})

	t.Run("SendBatch does not mutate input batch", func(t *testing.T) {
		env.reset(t)

		users := usersForShard(t, "shard-batch", shard2ID, 2)
		batch := &pgx.Batch{}
		for _, u := range users {
			batch.Queue(insertUserSQL, string(u.ID), u.Name, u.Age)
		}

		s2, err := env.client.ResolveID(shard2ID)
		require.NoError(t, err)
		br := s2.SendBatch(t.Context(), batch)
		for range users {
			tag, err := br.Exec()
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())
		}
		require.NoError(t, br.Close())
		require.Equal(t, insertUserSQL, batch.QueuedQueries[0].SQL)

		for _, u := range users {
			require.Equal(t, u, env.mustGetUser(t, shard2ID, u.ID))
		}
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("SendBatch reusable across shards", func(t *testing.T) {
		env.reset(t)

		batch := &pgx.Batch{}
		batch.Queue(`SELECT $1::int`, 42)

		for _, shardID := range []pgxsm.ShardID{shard1ID, shard2ID} {
			s, err := env.client.ResolveID(shardID)
			require.NoError(t, err)
			br := s.SendBatch(t.Context(), batch)
			rows, err := br.Query()
			require.NoError(t, err)
			var got int
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&got))
			require.Equal(t, 42, got)
			rows.Close()
			require.NoError(t, br.Close())
		}

		require.Len(t, batch.QueuedQueries, 1)
		require.Equal(t, `SELECT $1::int`, batch.QueuedQueries[0].SQL)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("SendBatch nil batch", func(t *testing.T) {
		env.reset(t)

		s, err := env.client.ResolveID(shard1ID)
		require.NoError(t, err)
		br := s.SendBatch(t.Context(), nil)
		require.EqualError(t, br.Close(), "batch is nil")
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("SendBatch error", func(t *testing.T) {
		env.reset(t)

		dup := usersForShard(t, "shard-batch-dup", shard1ID, 1)[0]
		env.insert(t, shard1ID, dup)

		batch := &pgx.Batch{}
		batch.Queue(insertUserSQL, string(dup.ID), dup.Name, dup.Age)

		s, err := env.client.ResolveID(shard1ID)
		require.NoError(t, err)
		br := s.SendBatch(t.Context(), batch)
		_, err = br.Exec()
		require.Error(t, err)
		require.Equal(t, "23505", pgxsm.SQLState(err))
		_ = br.Close()
		require.Equal(t, 0, env.client.InFlight())
		require.Equal(t, 1, env.count(t, shard1ID))
	})
}

func TestClient_ShardOperations(t *testing.T) {
	env := newTestEnv(t)

	t.Run("ExecShard", func(t *testing.T) {
		env.reset(t)

		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			u := usersForShard(t, "exec-shard", shard, 1)[0]
			tag, err := env.client.ExecShard(t.Context(), shard, insertUserSQL,
				string(u.ID), u.Name, u.Age)
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())
			require.Equal(t, u, env.mustGetUser(t, shard, u.ID))
		}

		_, err := env.client.ExecShard(t.Context(), 99, insertUserSQL, "id", "name", 1)
		require.ErrorContains(t, err, "not found")
	})

	t.Run("QueryShard", func(t *testing.T) {
		env.reset(t)

		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			want := usersForShard(t, "query-shard", shard, 2)
			env.insert(t, shard, want...)

			rows, err := env.client.QueryShard(t.Context(), shard, selectAllUsersSQL)
			require.NoError(t, err)
			require.ElementsMatch(t, want, scanTestUsers(t, rows))
		}

		rows, err := env.client.QueryShard(t.Context(), 99, selectAllUsersSQL)
		require.ErrorContains(t, err, "not found")
		require.Nil(t, rows)
		if rows != nil {
			rows.Close()
		}
	})

	t.Run("QueryRowShard", func(t *testing.T) {
		env.reset(t)

		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			want := usersForShard(t, "query-row-shard", shard, 1)[0]
			env.insert(t, shard, want)

			var (
				rawID string
				got   testUser
			)
			err := env.client.QueryRowShard(t.Context(), shard, selectUserSQL, string(want.ID)).
				Scan(&rawID, &got.Name, &got.Age)
			require.NoError(t, err)
			got.ID = testKey(rawID)
			require.Equal(t, want, got)
		}

		var id string
		err := env.client.QueryRowShard(t.Context(), 99, selectUserSQL, "missing").Scan(&id)
		require.ErrorContains(t, err, "not found")

		err = env.client.QueryRowShard(t.Context(), shard1ID, selectUserSQL, "missing").Scan(&id)
		require.ErrorIs(t, err, pgx.ErrNoRows)
	})

	t.Run("SendBatchShard", func(t *testing.T) {
		env.reset(t)

		users := usersForShard(t, "send-batch-shard", shard2ID, 2)
		batch := &pgx.Batch{}
		for _, u := range users {
			batch.Queue(insertUserSQL, string(u.ID), u.Name, u.Age)
		}

		br := env.client.SendBatchShard(t.Context(), shard2ID, batch)
		for range users {
			tag, err := br.Exec()
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())
		}
		require.NoError(t, br.Close())
		require.Equal(t, insertUserSQL, batch.QueuedQueries[0].SQL)

		for _, u := range users {
			require.Equal(t, u, env.mustGetUser(t, shard2ID, u.ID))
		}

		brNil := env.client.SendBatchShard(t.Context(), shard2ID, nil)
		require.EqualError(t, brNil.Close(), "batch is nil")

		brUnknown := env.client.SendBatchShard(t.Context(), 99, &pgx.Batch{})
		require.ErrorContains(t, brUnknown.Close(), "not found")
	})

	t.Run("Prehasher methods", func(t *testing.T) {
		env.reset(t)

		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			u := usersForShard(t, "prehasher", shard, 1)[0]

			tag, err := env.client.ExecPrehasher(t.Context(), u.ID, insertUserSQL,
				string(u.ID), u.Name, u.Age)
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())
			require.Equal(t, shard, shardForKey(t, u.ID))
			require.Equal(t, u, env.mustGetUser(t, shard, u.ID))

			var (
				rawID string
				got   testUser
			)
			err = env.client.QueryRowPrehasher(t.Context(), u.ID, selectUserSQL, string(u.ID)).
				Scan(&rawID, &got.Name, &got.Age)
			require.NoError(t, err)
			got.ID = testKey(rawID)
			require.Equal(t, u, got)

			rows, err := env.client.QueryPrehasher(t.Context(), u.ID, selectAllUsersSQL)
			require.NoError(t, err)
			require.Equal(t, []testUser{u}, scanTestUsers(t, rows))
		}

		var id string
		_, err := env.client.ExecPrehasher(t.Context(), nil, insertUserSQL, "id", "name", 1)
		require.ErrorContains(t, err, "prehasher key is nil")

		rows, err := env.client.QueryPrehasher(t.Context(), nil, selectAllUsersSQL)
		require.ErrorContains(t, err, "prehasher key is nil")
		if rows != nil {
			rows.Close()
		}

		missing := usersForShard(t, "prehasher-missing", shard1ID, 1)[0].ID
		err = env.client.QueryRowPrehasher(t.Context(), missing, selectUserSQL, "missing").Scan(&id)
		require.ErrorIs(t, err, pgx.ErrNoRows)

		err = env.client.QueryRowPrehasher(t.Context(), nil, selectUserSQL, "missing").Scan(&id)
		require.ErrorContains(t, err, "prehasher key is nil")
	})
}
