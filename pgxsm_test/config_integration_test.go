//go:build pgxsm_integration

package pgxsm_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func TestLoadConfig_Integration(t *testing.T) {
	dsn1 := requireEnv(t, envShard1DSN)
	dsn2 := requireEnv(t, envShard2DSN)

	yamlConfig := fmt.Sprintf(`
shards:
  - id: 0
    name: %s
    master_dsn: %q
  - id: 1
    name: %s
    master_dsn: %q
`, shard1Name, dsn1, shard2Name, dsn2)

	cfg, err := pgxsm.LoadConfig(strings.NewReader(yamlConfig))
	require.NoError(t, err)
	require.Len(t, cfg.Shards, 2)
	require.Equal(t, shard1ID, cfg.Shards[0].ID)
	require.Equal(t, shard1Name, cfg.Shards[0].Name)
	require.Equal(t, dsn1, cfg.Shards[0].MasterDSN)
	require.Equal(t, shard2ID, cfg.Shards[1].ID)
	require.Equal(t, shard2Name, cfg.Shards[1].Name)
	require.Equal(t, dsn2, cfg.Shards[1].MasterDSN)

	client, err := pgxsm.New(t.Context(), cfg, pgxsm.WithConcurrency(2))
	require.NoError(t, err)
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, client.Shutdown(shutdownCtx))
	})

	require.Equal(t, 2, client.Concurrency())
	require.NoError(t, client.Ping(t.Context()))
	require.Equal(t, []pgxsm.ShardID{shard1ID, shard2ID}, client.Shards())

	key := usersForShard(t, "config-integration", shard2ID, 1)[0].ID
	shard, err := client.ResolveKey(key)
	require.NoError(t, err)
	require.Equal(t, shard2ID, shard.ID())
	require.Equal(t, shard2Name, shard.Name())
}

func TestLoadConfig_StrictUnknownFields(t *testing.T) {
	dsn := requireEnv(t, envShard1DSN)

	cases := []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "top-level unknown field",
			yaml: fmt.Sprintf(`
shards:
  - id: 0
    name: shard-1
    master_dsn: %q
unknown: true
`, dsn),
			want: "unknown",
		},
		{
			name: "shard-level unknown field",
			yaml: fmt.Sprintf(`
shards:
  - id: 0
    name: shard-1
    master_dsn: %q
    weight: 10
`, dsn),
			want: "weight",
		},
		{
			name: "missing master dsn",
			yaml: `
shards:
  - id: 0
    name: shard-1
`,
			want: "DSN empty",
		},
		{
			name: "empty shards",
			yaml: `shards: []`,
			want: "at least one shard",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := pgxsm.LoadConfig(strings.NewReader(tc.yaml))
			require.Error(t, err)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestRouter_OrderIndependentIntegration(t *testing.T) {
	env := newTestEnv(t)

	work := []pgxsm.ShardSpec{
		{ID: shard1ID, Name: shard1Name},
		{ID: shard2ID, Name: shard2Name},
	}
	reversed := []pgxsm.ShardSpec{work[1], work[0]}

	r1, err := pgxsm.NewRouter(work)
	require.NoError(t, err)
	r2, err := pgxsm.NewRouter(reversed)
	require.NoError(t, err)

	require.Equal(t, r1.Shards(), r2.Shards())
	require.Equal(t, pgxsm.RendezvousHashVersion, r1.Version())

	counts := map[pgxsm.ShardID]int{}
	for i := range 100 {
		key := testKey(fmt.Sprintf("order-independent-%d", i))
		id1, err := r1.ShardForKey(key.Prehash())
		require.NoError(t, err)
		id2, err := r2.ShardForKey(key.Prehash())
		require.NoError(t, err)
		require.Equal(t, id1, id2)

		fromClient, err := env.client.ShardForKey(key.Prehash())
		require.NoError(t, err)
		require.Equal(t, id1, fromClient)
		counts[id1]++
	}
	require.Positive(t, counts[shard1ID])
	require.Positive(t, counts[shard2ID])
}

func TestClient_PoolOptionsIntegration(t *testing.T) {
	env := newTestEnv(t,
		pgxsm.WithPoolOptions(
			pgxsm.WithPoolMaxConns(2),
			pgxsm.WithPoolMinConns(1),
			pgxsm.WithPoolMaxConnIdleTime(30*time.Second),
			pgxsm.WithPoolHealthCheckPeriod(10*time.Second),
			pgxsm.WithPoolMaxConnLifetime(time.Minute),
		),
	)

	for _, role := range []pgxsm.ClusterRole{pgxsm.RoleMaster, pgxsm.RoleSync, pgxsm.RoleAsync} {
		stats := env.client.StatsForRole(role)
		require.Len(t, stats, 2)
		for _, shard := range []pgxsm.ShardID{shard1ID, shard2ID} {
			st, ok := stats[shard]
			require.True(t, ok)
			require.Equal(t, int32(2), st.MaxConns())
		}
	}
}
