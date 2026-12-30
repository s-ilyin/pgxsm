package prometheus_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/s-ilyin/pgxsm"
	pgxsmprom "github.com/s-ilyin/pgxsm/contrib/prometheus"
)

type fakeStatsProvider struct {
	stats map[pgxsm.ClusterRole]map[pgxsm.ShardID]*pgxpool.Stat
	names map[pgxsm.ShardID]string
}

func (f *fakeStatsProvider) StatsForRole(role pgxsm.ClusterRole) map[pgxsm.ShardID]*pgxpool.Stat {
	return f.stats[role]
}

func (f *fakeStatsProvider) ShardName(id pgxsm.ShardID) (string, error) {
	if name, ok := f.names[id]; ok {
		return name, nil
	}
	return "", errors.New("unknown shard")
}

func lazyPoolStat(t *testing.T, maxConns int32) *pgxpool.Stat {
	t.Helper()

	cfg, err := pgxpool.ParseConfig("postgres://user:pass@127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool.Stat()
}

func TestPoolCollectorCollectsAllRoles(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	source := &fakeStatsProvider{
		stats: map[pgxsm.ClusterRole]map[pgxsm.ShardID]*pgxpool.Stat{
			pgxsm.RoleMaster: {
				1: lazyPoolStat(t, 7),
			},
			pgxsm.RoleSync: {
				0: lazyPoolStat(t, 5),
			},
		},
		names: map[pgxsm.ShardID]string{
			0: "shard-1",
			1: "shard-2",
		},
	}
	if err := pgxsmprom.RegisterPoolCollector(reg, source); err != nil {
		t.Fatalf("RegisterPoolCollector: %v", err)
	}

	states := map[string]float64{
		"total":        0,
		"idle":         0,
		"acquired":     0,
		"constructing": 0,
		"max":          7,
	}
	for state, want := range states {
		got := gaugeValue(t, reg, "pgxsm_pool_connections", map[string]string{
			"shard_id":   "1",
			"shard_name": "shard-2",
			"role":       "master",
			"state":      state,
		})
		if got != want {
			t.Fatalf("pool_connections state=%s = %v, want %v", state, got, want)
		}
	}

	if got := gaugeValue(t, reg, "pgxsm_pool_connections", map[string]string{
		"shard_id":   "0",
		"shard_name": "shard-1",
		"role":       "sync",
		"state":      "max",
	}); got != 5 {
		t.Fatalf("sync pool max = %v, want 5", got)
	}

	counterLabels := map[string]string{
		"shard_id":   "0",
		"shard_name": "shard-1",
		"role":       "sync",
	}
	for _, name := range []string{
		"pgxsm_pool_acquires_total",
		"pgxsm_pool_acquire_duration_seconds_total",
		"pgxsm_pool_empty_acquires_total",
		"pgxsm_pool_canceled_acquires_total",
		"pgxsm_pool_new_connections_total",
		"pgxsm_pool_max_lifetime_destroyed_connections_total",
		"pgxsm_pool_max_idle_destroyed_connections_total",
	} {
		if got := counterValue(t, reg, name, counterLabels); got != 0 {
			t.Fatalf("%s = %v, want 0", name, got)
		}
	}
}

func TestPoolCollectorFallsBackToShardID(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	source := &fakeStatsProvider{
		stats: map[pgxsm.ClusterRole]map[pgxsm.ShardID]*pgxpool.Stat{
			pgxsm.RoleMaster: {
				3: lazyPoolStat(t, 2),
				4: nil,
			},
		},
	}
	if err := pgxsmprom.RegisterPoolCollector(reg, source, pgxsmprom.WithNamespace("custom")); err != nil {
		t.Fatalf("RegisterPoolCollector: %v", err)
	}

	if got := gaugeValue(t, reg, "custom_pool_connections", map[string]string{
		"shard_id":   "3",
		"shard_name": "3",
		"role":       "master",
		"state":      "max",
	}); got != 2 {
		t.Fatalf("fallback pool max = %v, want 2", got)
	}

	for _, metric := range findFamily(t, reg, "custom_pool_connections").GetMetric() {
		for _, label := range metric.GetLabel() {
			if label.GetName() == "shard_id" && label.GetValue() == "4" {
				t.Fatalf("nil stat must be skipped, got metric %v", metric)
			}
		}
	}
}

func TestPoolCollectorNilSourceAndDuplicateRegistration(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	collector := pgxsmprom.NewPoolCollector(nil)
	// Nil source не должен паниковать.
	collector.Collect(make(chan prometheus.Metric, 16))

	if err := pgxsmprom.RegisterPoolCollector(reg, nil); err != nil {
		t.Fatalf("RegisterPoolCollector: %v", err)
	}
	if err := pgxsmprom.RegisterPoolCollector(reg, nil); err == nil {
		t.Fatal("expected duplicate registration error")
	}
}
