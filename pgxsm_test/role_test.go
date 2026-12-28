//go:build pgxsm_integration

package pgxsm_test

import (
	"testing"
	"time"

	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

const invalidRole = pgxsm.ClusterRole(99)

func TestClient_WithRole(t *testing.T) {
	env := newTestEnv(t)

	for _, role := range []pgxsm.ClusterRole{pgxsm.RoleMaster, pgxsm.RoleSync, pgxsm.RoleAsync} {
		t.Run(role.String(), func(t *testing.T) {
			env.reset(t)

			roleDB, err := env.client.WithRole(role)
			require.NoError(t, err)
			require.Equal(t, role, roleDB.Role())
			require.NoError(t, roleDB.Ping(t.Context()))
			require.Len(t, roleDB.Stats(), 2)
			require.Len(t, roleDB.StatsForRole(role), 2)
			require.Equal(t, env.client.Shards(), roleDB.Shards())

			u := usersForShard(t, "with-role-"+role.String(), shard1ID, 1)[0]
			// В локальном и CI окружении роли реплик указывают на тот же
			// PostgreSQL, поэтому запись через любую роль допустима.
			_, err = roleDB.ExecPrehasher(t.Context(), u.ID, insertUserSQL,
				string(u.ID), u.Name, u.Age)
			require.NoError(t, err)

			s, err := roleDB.ResolveKey(u.ID)
			require.NoError(t, err)
			require.Equal(t, role, s.Role())
			require.Equal(t, shardForKey(t, u.ID), s.ID())

			var (
				rawID string
				got   testUser
			)
			err = roleDB.QueryRowPrehasher(t.Context(), u.ID, selectUserSQL, string(u.ID)).
				Scan(&rawID, &got.Name, &got.Age)
			require.NoError(t, err)
			got.ID = testKey(rawID)
			require.Equal(t, u, got)
		})
	}

	t.Run("root client stays master", func(t *testing.T) {
		require.Equal(t, pgxsm.RoleMaster, env.client.Role())

		view, err := env.client.WithRole(pgxsm.RoleAsync)
		require.NoError(t, err)
		require.Equal(t, pgxsm.RoleAsync, view.Role())
		require.Equal(t, pgxsm.RoleMaster, env.client.Role())
	})
}

func TestClient_WithRole_Unavailable(t *testing.T) {
	dsn1 := requireEnv(t, envShard1DSN)
	dsn2 := requireEnv(t, envShard2DSN)
	env := newTestEnvWithConfig(t, testConfigWithRoles(dsn1, "", "", dsn2, "", ""))

	for _, role := range []pgxsm.ClusterRole{pgxsm.RoleSync, pgxsm.RoleAsync} {
		t.Run(role.String(), func(t *testing.T) {
			_, err := env.client.WithRole(role)
			require.ErrorIs(t, err, pgxsm.ErrRoleUnavailable)
			require.Contains(t, err.Error(), role.String())

			// Автоматического fallback на мастер нет: PingRole возвращает
			// ошибку по каждому шарду с ErrRoleUnavailable.
			err = env.client.PingRole(t.Context(), role)
			require.Error(t, err)
			require.ErrorIs(t, err, pgxsm.ErrRoleUnavailable)

			var multi *pgxsm.MultiShardError
			require.ErrorAs(t, err, &multi)
			require.Len(t, multi.Errs, 2)
			for _, shardErr := range multi.Errs {
				require.Equal(t, role, shardErr.Role)
				require.ErrorIs(t, shardErr, pgxsm.ErrRoleUnavailable)
			}
			require.Equal(t, shard1ID, multi.Errs[0].ShardID)
			require.Equal(t, shard2ID, multi.Errs[1].ShardID)

			require.Empty(t, env.client.StatsForRole(role))
		})
	}

	t.Run("invalid role", func(t *testing.T) {
		_, err := env.client.WithRole(invalidRole)
		require.ErrorIs(t, err, pgxsm.ErrInvalidRole)

		err = env.client.PingRole(t.Context(), invalidRole)
		require.ErrorIs(t, err, pgxsm.ErrInvalidRole)

		require.Empty(t, env.client.StatsForRole(invalidRole))
	})

	t.Run("master is still available", func(t *testing.T) {
		masterDB, err := env.client.WithRole(pgxsm.RoleMaster)
		require.NoError(t, err)
		require.Equal(t, pgxsm.RoleMaster, masterDB.Role())
		require.NoError(t, masterDB.Ping(t.Context()))
	})
}

func TestClient_WithRole_ReplicaRouting(t *testing.T) {
	dsn1 := requireEnv(t, envShard1DSN)
	dsn2 := requireEnv(t, envShard2DSN)

	// Реплики имитируются тем же сервером с read-only сессиями: запись через
	// реплику падает с SQLSTATE 25006, а чтение видит закоммиченные мастером строки.
	ro1 := readOnlyDSN(t, dsn1)
	ro2 := readOnlyDSN(t, dsn2)
	env := newTestEnvWithConfig(t, testConfigWithRoles(dsn1, ro1, ro1, dsn2, ro2, ro2))

	env.reset(t)
	masterUser := usersForShard(t, "replica-master", shard1ID, 1)[0]
	_, err := env.client.ExecPrehasher(t.Context(), masterUser.ID, insertUserSQL,
		string(masterUser.ID), masterUser.Name, masterUser.Age)
	require.NoError(t, err)

	for _, role := range []pgxsm.ClusterRole{pgxsm.RoleSync, pgxsm.RoleAsync} {
		t.Run(role.String(), func(t *testing.T) {
			roleDB, err := env.client.WithRole(role)
			require.NoError(t, err)

			// Чтение через реплику идёт в её пул и видит строку мастера.
			var (
				rawID string
				got   testUser
			)
			err = roleDB.QueryRowPrehasher(t.Context(), masterUser.ID, selectUserSQL,
				string(masterUser.ID)).Scan(&rawID, &got.Name, &got.Age)
			require.NoError(t, err)
			got.ID = testKey(rawID)
			require.Equal(t, masterUser, got)

			blocked := usersForShard(t, "replica-write-"+role.String(), shard1ID, 1)[0]

			// Одиночная запись через реплику отклоняется PostgreSQL.
			_, err = roleDB.ExecPrehasher(t.Context(), blocked.ID, insertUserSQL,
				string(blocked.ID), blocked.Name, blocked.Age)
			require.Error(t, err)
			require.Equal(t, "25006", pgxsm.SQLState(err))
			require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
			env.assertUserAbsent(t, shard1ID, blocked.ID)

			// Массовая операция через роль оборачивает ошибку в ShardError
			// с ID/именем шарда и ролью.
			result, err := pgxsm.Exec(t.Context(), roleDB, []testUser{blocked},
				testUserPrehash, insertUserQuery)
			require.Error(t, err)
			require.NotNil(t, result)

			var multi *pgxsm.MultiShardError
			require.ErrorAs(t, err, &multi)
			require.Len(t, multi.Errs, 1)
			require.Equal(t, shard1ID, multi.Errs[0].ShardID)
			require.Equal(t, shard1Name, multi.Errs[0].ShardName)
			require.Equal(t, role, multi.Errs[0].Role)
			require.Contains(t, multi.Errs[0].Error(), "("+role.String()+")")
			require.Equal(t, "25006", pgxsm.SQLState(err))
			require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
			require.Contains(t, result.BatchResults, shard1ID)
			require.Equal(t, role, result.BatchResults[shard1ID].Role)
			env.assertUserAbsent(t, shard1ID, blocked.ID)
		})
	}
}

func TestClientWithRole_BulkQueries(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	users := append(
		usersForShard(t, "role-bulk-s1", shard1ID, 2),
		usersForShard(t, "role-bulk-s2", shard2ID, 2)...,
	)
	_, err := pgxsm.Exec(t.Context(), env.client, users, testUserPrehash, insertUserQuery)
	require.NoError(t, err)

	roleDB, err := env.client.WithRole(pgxsm.RoleAsync)
	require.NoError(t, err)

	names, err := pgxsm.Query(t.Context(), roleDB, users, testUserPrehash, selectUserNameQuery, scanName)
	require.NoError(t, err)
	wantNames := make([]string, len(users))
	for i, u := range users {
		wantNames[i] = u.Name
	}
	require.ElementsMatch(t, wantNames, names)

	ids, err := pgxsm.ForEachRow(t.Context(), roleDB, scanID,
		`SELECT id FROM users WHERE age >= $1`, 0)
	require.NoError(t, err)
	wantIDs := make([]string, len(users))
	for i, u := range users {
		wantIDs[i] = string(u.ID)
	}
	require.ElementsMatch(t, wantIDs, ids)

	// Запись через role-bound представление (на мастере) работает.
	extra := usersForShard(t, "role-bulk-extra", shard2ID, 1)[0]
	_, err = roleDB.ExecPrehasher(t.Context(), extra.ID, insertUserSQL,
		string(extra.ID), extra.Name, extra.Age)
	require.NoError(t, err)
	require.Equal(t, extra, env.mustGetUser(t, shard2ID, extra.ID))
}

func TestClient_Ping(t *testing.T) {
	env := newTestEnv(t)

	require.NoError(t, env.client.Ping(t.Context()))
	require.NoError(t, env.client.PingRole(t.Context(), pgxsm.RoleMaster))
	require.NoError(t, env.client.PingRole(t.Context(), pgxsm.RoleSync))
	require.NoError(t, env.client.PingRole(t.Context(), pgxsm.RoleAsync))

	err := env.client.PingRole(t.Context(), invalidRole)
	require.ErrorIs(t, err, pgxsm.ErrInvalidRole)
}

func TestClient_StatsForRole(t *testing.T) {
	env := newTestEnv(t)

	for _, role := range []pgxsm.ClusterRole{pgxsm.RoleMaster, pgxsm.RoleSync, pgxsm.RoleAsync} {
		t.Run(role.String(), func(t *testing.T) {
			stats := env.client.StatsForRole(role)
			require.Len(t, stats, 2)
			for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
				st, ok := stats[shard]
				require.True(t, ok)
				require.NotNil(t, st)
				require.GreaterOrEqual(t, st.MaxConns(), int32(1))
			}

			roleDB, err := env.client.WithRole(role)
			require.NoError(t, err)
			require.Len(t, roleDB.Stats(), 2)
			require.Len(t, roleDB.StatsForRole(role), 2)
		})
	}

	t.Run("invalid role", func(t *testing.T) {
		require.Empty(t, env.client.StatsForRole(invalidRole))
	})

	t.Run("stats reflect in-flight slow query", func(t *testing.T) {
		env.reset(t)

		done := make(chan error, 1)
		go func() {
			_, err := env.client.ExecShard(t.Context(), shard1ID, slowExecSQL(0.3))
			done <- err
		}()

		require.Eventually(t, func() bool {
			st := env.client.StatsForRole(pgxsm.RoleMaster)[shard1ID]
			return st != nil && st.AcquiredConns() > 0
		}, 2*time.Second, 5*time.Millisecond)

		require.NoError(t, <-done)
		require.Equal(t, 0, env.client.InFlight())
	})
}
