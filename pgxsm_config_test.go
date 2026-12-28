package pgxsm_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func TestConfig_Validate(t *testing.T) {
	t.Parallel()

	validShard := func() pgxsm.ShardSpec {
		return pgxsm.ShardSpec{
			ID:        0,
			Name:      "shard-1",
			MasterDSN: "postgres://user@localhost:5432/db",
		}
	}

	t.Run("valid config", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{
			Shards: []pgxsm.ShardSpec{
				validShard(),
				{
					ID:        7,
					Name:      "shard-2",
					MasterDSN: "postgres://user@localhost:5433/db",
					SyncDSN:   "postgres://user@localhost:5434/db",
					AsyncDSN:  "postgres://user@localhost:5435/db",
				},
			},
		}
		require.NoError(t, cfg.Validate())
	})

	t.Run("no shards", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "at least one shard required")
	})

	t.Run("empty name", func(t *testing.T) {
		t.Parallel()
		sh := validShard()
		sh.Name = "   "
		cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{sh}}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "name empty")
	})

	t.Run("invalid name", func(t *testing.T) {
		t.Parallel()
		for _, name := range []string{"shard 1", "шард", "shard/1", " shard_1", "shard_1 "} {
			sh := validShard()
			sh.Name = name
			cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{sh}}
			err := cfg.Validate()
			require.Error(t, err, "name %q must be rejected", name)
			require.Contains(t, err.Error(), "must contain only")
		}
	})

	t.Run("duplicate name", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{
			validShard(),
			{ID: 1, Name: "shard-1", MasterDSN: "postgres://localhost/db2"},
		}}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "duplicate shard name")
	})

	t.Run("duplicate id", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{
			validShard(),
			{ID: 0, Name: "shard-2", MasterDSN: "postgres://localhost/db2"},
		}}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "duplicate shard id 0")
	})

	t.Run("empty master dsn", func(t *testing.T) {
		t.Parallel()
		sh := validShard()
		sh.MasterDSN = "  "
		cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{sh}}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "DSN empty")
	})

	t.Run("whitespace sync and async dsn", func(t *testing.T) {
		t.Parallel()

		syncShard := validShard()
		syncShard.SyncDSN = " \t "
		err := (pgxsm.Config{Shards: []pgxsm.ShardSpec{syncShard}}).Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "sync DSN empty")

		asyncShard := validShard()
		asyncShard.AsyncDSN = "  "
		err = (pgxsm.Config{Shards: []pgxsm.ShardSpec{asyncShard}}).Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "async DSN empty")
	})
}

func TestConfigClone(t *testing.T) {
	t.Parallel()

	cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{
		{ID: 0, Name: "shard-1", MasterDSN: "postgres://localhost/db"},
	}}

	cp := pgxsm.CloneConfigForTest(cfg)
	cp.Shards[0].Name = "changed"

	require.Equal(t, "shard-1", cfg.Shards[0].Name)
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()

	valid := `shards:
  - id: 0
    name: shard-1
    master_dsn: "postgres://user@localhost:5432/db"
    sync_dsn: "postgres://user@localhost:5433/db"
    async_dsn: "postgres://user@localhost:5434/db"
  - id: 5
    name: shard-2
    master_dsn: "postgres://user@localhost:5432/db2"
`

	t.Run("valid yaml", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxsm.LoadConfig(strings.NewReader(valid))
		require.NoError(t, err)
		require.Len(t, cfg.Shards, 2)
		require.Equal(t, pgxsm.ShardID(0), cfg.Shards[0].ID)
		require.Equal(t, "shard-1", cfg.Shards[0].Name)
		require.Equal(t, "postgres://user@localhost:5433/db", cfg.Shards[0].SyncDSN)
		require.Equal(t, "postgres://user@localhost:5434/db", cfg.Shards[0].AsyncDSN)
		require.Equal(t, pgxsm.ShardID(5), cfg.Shards[1].ID)
		require.Empty(t, cfg.Shards[1].SyncDSN)
	})

	t.Run("invalid yaml", func(t *testing.T) {
		t.Parallel()
		_, err := pgxsm.LoadConfig(strings.NewReader("shards: ["))
		require.Error(t, err)
		require.Contains(t, err.Error(), "decode config")
	})

	t.Run("unknown field", func(t *testing.T) {
		t.Parallel()
		_, err := pgxsm.LoadConfig(strings.NewReader(`
shards:
  - id: 0
    name: shard-1
    master_dsn: "postgres://localhost/db"
    unknown_field: value
`))
		require.Error(t, err)
		require.Contains(t, err.Error(), "decode config")
		require.Contains(t, err.Error(), "unknown_field")
	})

	t.Run("invalid config", func(t *testing.T) {
		t.Parallel()
		_, err := pgxsm.LoadConfig(strings.NewReader("shards: []\n"))
		require.Error(t, err)
		require.Contains(t, err.Error(), "at least one shard required")
	})

	t.Run("empty reader", func(t *testing.T) {
		t.Parallel()
		_, err := pgxsm.LoadConfig(strings.NewReader(""))
		require.Error(t, err)
		require.Contains(t, err.Error(), "decode config")
	})
}

func TestLoadConfigFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "pgxsm.yaml")
	content := `shards:
  - id: 10
    name: loyalty-balance-1
    master_dsn: "postgres://user@localhost:5432/db"
`
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))

	cfg, err := pgxsm.LoadConfigFile(path)
	require.NoError(t, err)
	require.Len(t, cfg.Shards, 1)
	require.Equal(t, pgxsm.ShardID(10), cfg.Shards[0].ID)
	require.Equal(t, "loyalty-balance-1", cfg.Shards[0].Name)

	_, err = pgxsm.LoadConfigFile(filepath.Join(dir, "missing.yaml"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "open config")
}

func TestNew_ConfigErrors(t *testing.T) {
	t.Parallel()

	t.Run("validation error", func(t *testing.T) {
		t.Parallel()
		client, err := pgxsm.New(t.Context(), pgxsm.Config{})
		require.Error(t, err)
		require.Nil(t, client)
		require.Contains(t, err.Error(), "at least one shard required")
	})

	t.Run("invalid replica DSN fails before connecting", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			name string
			spec pgxsm.ShardSpec
			role string
		}{
			{
				name: "sync",
				spec: pgxsm.ShardSpec{
					ID:        0,
					Name:      "shard-1",
					MasterDSN: "postgres://user@localhost:1/db",
					SyncDSN:   "invalid-dsn://%%%",
				},
				role: "sync",
			},
			{
				name: "async",
				spec: pgxsm.ShardSpec{
					ID:        0,
					Name:      "shard-1",
					MasterDSN: "postgres://user@localhost:1/db",
					AsyncDSN:  "invalid-dsn://%%%",
				},
				role: "async",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{tc.spec}}
				client, err := pgxsm.New(t.Context(), cfg)
				require.Error(t, err)
				require.Nil(t, client)
				require.Contains(t, err.Error(), "failed to parse DSN")
				require.Contains(t, err.Error(), ", "+tc.role+")")
			})
		}
	})
}

func TestNew_UnreachableMaster(t *testing.T) {
	t.Parallel()

	cfg := pgxsm.Config{Shards: []pgxsm.ShardSpec{{
		ID:        0,
		Name:      "shard-1",
		MasterDSN: "postgres://127.0.0.1:1/db?sslmode=disable&connect_timeout=1",
	}}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	client, err := pgxsm.New(ctx, cfg)
	require.Error(t, err)
	require.Nil(t, client)
	require.Contains(t, err.Error(), "is not reachable")
}
