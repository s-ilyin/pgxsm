package otelpgxsm

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxsm"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// StatsProvider — источник статистики пулов для RegisterPoolMetrics.
// Ему удовлетворяет *pgxsm.Client (включая role-bound представления).
type StatsProvider interface {
	StatsForRole(role pgxsm.ClusterRole) map[pgxsm.ShardID]*pgxpool.Stat
	ShardName(shardID pgxsm.ShardID) (string, error)
}

var _ StatsProvider = (*pgxsm.Client)(nil)

var clusterRoles = [...]pgxsm.ClusterRole{
	pgxsm.RoleMaster,
	pgxsm.RoleSync,
	pgxsm.RoleAsync,
}

// RegisterPoolMetrics регистрирует observable-метрики пулов через
// StatsForRole и возвращает metric.Registration для отмены регистрации.
//
// Метрики:
//   - pgxsm.pool.connections{shard_id, shard_name, role, state} (gauge);
//   - pgxsm.pool.acquires{shard_id, shard_name, role} (observable counter);
//   - pgxsm.pool.acquire.duration{shard_id, shard_name, role} (observable counter, unit s);
//   - pgxsm.pool.empty_acquires{shard_id, shard_name, role} (observable counter);
//   - pgxsm.pool.canceled_acquires{shard_id, shard_name, role} (observable counter);
//   - pgxsm.pool.new_connections{shard_id, shard_name, role} (observable counter);
//   - pgxsm.pool.max_lifetime_destroyed_connections{shard_id, shard_name, role} (observable counter);
//   - pgxsm.pool.max_idle_destroyed_connections{shard_id, shard_name, role} (observable counter).
func RegisterPoolMetrics(meter metric.Meter, source StatsProvider) (metric.Registration, error) {
	if meter == nil {
		return nil, errors.New("register pgxsm pool metrics: meter is nil")
	}
	if source == nil {
		return nil, errors.New("register pgxsm pool metrics: stats provider is nil")
	}

	connections, err := meter.Int64ObservableGauge(
		"pgxsm.pool.connections",
		metric.WithDescription("Current pgxsm pool connection counts by state."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.pool.connections gauge: %w", err)
	}
	acquires, err := meter.Int64ObservableCounter(
		"pgxsm.pool.acquires",
		metric.WithDescription("Total number of successful acquires from pgxsm pools."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.pool.acquires counter: %w", err)
	}
	acquireDuration, err := meter.Float64ObservableCounter(
		"pgxsm.pool.acquire.duration",
		metric.WithDescription("Total time spent acquiring connections from pgxsm pools."),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.pool.acquire.duration counter: %w", err)
	}
	emptyAcquires, err := meter.Int64ObservableCounter(
		"pgxsm.pool.empty_acquires",
		metric.WithDescription("Total number of acquires that had to wait for a pgxsm pool connection."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.pool.empty_acquires counter: %w", err)
	}
	canceledAcquires, err := meter.Int64ObservableCounter(
		"pgxsm.pool.canceled_acquires",
		metric.WithDescription("Total number of canceled acquires from pgxsm pools."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.pool.canceled_acquires counter: %w", err)
	}
	newConnections, err := meter.Int64ObservableCounter(
		"pgxsm.pool.new_connections",
		metric.WithDescription("Total number of new connections opened in pgxsm pools."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.pool.new_connections counter: %w", err)
	}
	lifetimeDestroyed, err := meter.Int64ObservableCounter(
		"pgxsm.pool.max_lifetime_destroyed_connections",
		metric.WithDescription("Total number of pgxsm pool connections destroyed due to max lifetime."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.pool.max_lifetime_destroyed_connections counter: %w", err)
	}
	idleDestroyed, err := meter.Int64ObservableCounter(
		"pgxsm.pool.max_idle_destroyed_connections",
		metric.WithDescription("Total number of pgxsm pool connections destroyed due to max idle time."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.pool.max_idle_destroyed_connections counter: %w", err)
	}

	return meter.RegisterCallback(
		func(_ context.Context, obs metric.Observer) error {
			observePoolStats(
				obs,
				source,
				connections,
				acquires,
				acquireDuration,
				emptyAcquires,
				canceledAcquires,
				newConnections,
				lifetimeDestroyed,
				idleDestroyed,
			)
			return nil
		},
		connections,
		acquires,
		acquireDuration,
		emptyAcquires,
		canceledAcquires,
		newConnections,
		lifetimeDestroyed,
		idleDestroyed,
	)
}

func observePoolStats(
	obs metric.Observer,
	source StatsProvider,
	connections metric.Int64ObservableGauge,
	acquires metric.Int64ObservableCounter,
	acquireDuration metric.Float64ObservableCounter,
	emptyAcquires metric.Int64ObservableCounter,
	canceledAcquires metric.Int64ObservableCounter,
	newConnections metric.Int64ObservableCounter,
	lifetimeDestroyed metric.Int64ObservableCounter,
	idleDestroyed metric.Int64ObservableCounter,
) {
	for _, role := range clusterRoles {
		stats := source.StatsForRole(role)
		if len(stats) == 0 {
			continue
		}

		ids := make([]pgxsm.ShardID, 0, len(stats))
		for id := range stats {
			ids = append(ids, id)
		}
		slices.Sort(ids)

		for _, id := range ids {
			stat := stats[id]
			if stat == nil {
				continue
			}

			shardName := id.String()
			if name, err := source.ShardName(id); err == nil && name != "" {
				shardName = name
			}

			base := []attribute.KeyValue{
				attribute.String("pgxsm.shard.id", id.String()),
				attribute.String("pgxsm.shard.name", shardName),
				attribute.String("pgxsm.role", role.String()),
			}

			for _, state := range []struct {
				name  string
				value int64
			}{
				{name: "total", value: int64(stat.TotalConns())},
				{name: "idle", value: int64(stat.IdleConns())},
				{name: "acquired", value: int64(stat.AcquiredConns())},
				{name: "constructing", value: int64(stat.ConstructingConns())},
				{name: "max", value: int64(stat.MaxConns())},
			} {
				attrs := make([]attribute.KeyValue, 0, len(base)+1)
				attrs = append(attrs, base...)
				attrs = append(attrs, attribute.String("state", state.name))
				obs.ObserveInt64(connections, state.value, metric.WithAttributes(attrs...))
			}

			opt := metric.WithAttributes(base...)
			obs.ObserveInt64(acquires, stat.AcquireCount(), opt)
			obs.ObserveFloat64(acquireDuration, stat.AcquireDuration().Seconds(), opt)
			obs.ObserveInt64(emptyAcquires, stat.EmptyAcquireCount(), opt)
			obs.ObserveInt64(canceledAcquires, stat.CanceledAcquireCount(), opt)
			obs.ObserveInt64(newConnections, stat.NewConnsCount(), opt)
			obs.ObserveInt64(lifetimeDestroyed, stat.MaxLifetimeDestroyCount(), opt)
			obs.ObserveInt64(idleDestroyed, stat.MaxIdleDestroyCount(), opt)
		}
	}
}
