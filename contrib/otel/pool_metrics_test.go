package otelpgxsm_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxsm"
	otelpgxsm "github.com/s-ilyin/pgxsm/contrib/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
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

func TestRegisterPoolMetrics(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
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

	registration, err := otelpgxsm.RegisterPoolMetrics(tt.meter, source)
	if err != nil {
		t.Fatalf("RegisterPoolMetrics: %v", err)
	}
	t.Cleanup(func() {
		_ = registration.Unregister()
	})

	metrics := tt.collect(t)

	for _, state := range []struct {
		name  string
		value int64
	}{
		{name: "total", value: 0},
		{name: "idle", value: 0},
		{name: "acquired", value: 0},
		{name: "constructing", value: 0},
		{name: "max", value: 7},
	} {
		got := gaugeValue(t, metrics, "pgxsm.pool.connections", map[string]any{
			"pgxsm.shard.id":   "1",
			"pgxsm.shard.name": "shard-2",
			"pgxsm.role":       "master",
			"state":            state.name,
		})
		if got != state.value {
			t.Fatalf("pool.connections state=%s = %v, want %v", state.name, got, state.value)
		}
	}

	if got := gaugeValue(t, metrics, "pgxsm.pool.connections", map[string]any{
		"pgxsm.shard.id":   "0",
		"pgxsm.shard.name": "shard-1",
		"pgxsm.role":       "sync",
		"state":            "max",
	}); got != 5 {
		t.Fatalf("sync pool max = %v, want 5", got)
	}

	base := map[string]any{
		"pgxsm.shard.id":   "0",
		"pgxsm.shard.name": "shard-1",
		"pgxsm.role":       "sync",
	}
	for _, name := range []string{
		"pgxsm.pool.acquires",
		"pgxsm.pool.empty_acquires",
		"pgxsm.pool.canceled_acquires",
		"pgxsm.pool.new_connections",
		"pgxsm.pool.max_lifetime_destroyed_connections",
		"pgxsm.pool.max_idle_destroyed_connections",
	} {
		if got := sumValue(t, metrics, name, base); got != 0 {
			t.Fatalf("%s = %v, want 0", name, got)
		}
	}

	if got := floatSumValue(t, metrics, "pgxsm.pool.acquire.duration", base); got != 0 {
		t.Fatalf("pool.acquire.duration = %v, want 0", got)
	}
}

func TestRegisterPoolMetricsFallsBackToShardID(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
	source := &fakeStatsProvider{
		stats: map[pgxsm.ClusterRole]map[pgxsm.ShardID]*pgxpool.Stat{
			pgxsm.RoleMaster: {
				3: lazyPoolStat(t, 2),
				4: nil,
			},
		},
	}

	registration, err := otelpgxsm.RegisterPoolMetrics(tt.meter, source)
	if err != nil {
		t.Fatalf("RegisterPoolMetrics: %v", err)
	}
	t.Cleanup(func() {
		_ = registration.Unregister()
	})

	metrics := tt.collect(t)
	if got := gaugeValue(t, metrics, "pgxsm.pool.connections", map[string]any{
		"pgxsm.shard.id":   "3",
		"pgxsm.shard.name": "3",
		"pgxsm.role":       "master",
		"state":            "max",
	}); got != 2 {
		t.Fatalf("fallback pool max = %v, want 2", got)
	}

	gauge, ok := metrics["pgxsm.pool.connections"].Data.(metricdata.Gauge[int64])
	if !ok {
		t.Fatalf("pool.connections is %T, want Gauge[int64]", metrics["pgxsm.pool.connections"].Data)
	}
	for _, point := range gauge.DataPoints {
		if attrsValue(t, point.Attributes, "pgxsm.shard.id") == "4" {
			t.Fatalf("nil stat must be skipped, got point %v", point)
		}
	}
}

func TestRegisterPoolMetricsValidation(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
	if _, err := otelpgxsm.RegisterPoolMetrics(nil, &fakeStatsProvider{}); err == nil {
		t.Fatal("expected error for nil meter")
	}
	if _, err := otelpgxsm.RegisterPoolMetrics(tt.meter, nil); err == nil {
		t.Fatal("expected error for nil stats provider")
	}
}

func gaugeValue(
	t *testing.T,
	metrics map[string]metricdata.Metrics,
	name string,
	want map[string]any,
) int64 {
	t.Helper()

	metricValue, ok := metrics[name]
	if !ok {
		t.Fatalf("metric %q not found in %v", name, metrics)
	}
	gauge, ok := metricValue.Data.(metricdata.Gauge[int64])
	if !ok {
		t.Fatalf("metric %q is %T, want Gauge[int64]", name, metricValue.Data)
	}
	for _, point := range gauge.DataPoints {
		if metricValues(point.Attributes, want) {
			return point.Value
		}
	}
	t.Fatalf("metric %q with attributes %v not found in %v", name, want, gauge)
	return 0
}

func floatSumValue(
	t *testing.T,
	metrics map[string]metricdata.Metrics,
	name string,
	want map[string]any,
) float64 {
	t.Helper()

	metricValue, ok := metrics[name]
	if !ok {
		t.Fatalf("metric %q not found in %v", name, metrics)
	}
	sum, ok := metricValue.Data.(metricdata.Sum[float64])
	if !ok {
		t.Fatalf("metric %q is %T, want Sum[float64]", name, metricValue.Data)
	}
	for _, point := range sum.DataPoints {
		if metricValues(point.Attributes, want) {
			return point.Value
		}
	}
	t.Fatalf("metric %q with attributes %v not found in %v", name, want, sum)
	return 0
}

func attrsValue(t *testing.T, attrs attribute.Set, key string) string {
	t.Helper()

	value, ok := attrs.Value(attribute.Key(key))
	if !ok {
		return ""
	}
	return value.String()
}
