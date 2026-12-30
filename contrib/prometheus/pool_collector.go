package prometheus

import (
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/s-ilyin/pgxsm"
)

// StatsProvider — источник статистики пулов для PoolCollector.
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

// PoolCollector собирает метрики пулов соединений из StatsForRole.
//
// Метрики:
//   - pgxsm_pool_connections{shard_id, shard_name, role, state="total|idle|acquired|constructing|max"};
//   - pgxsm_pool_acquires_total{shard_id, shard_name, role};
//   - pgxsm_pool_acquire_duration_seconds_total{shard_id, shard_name, role};
//   - pgxsm_pool_empty_acquires_total{shard_id, shard_name, role};
//   - pgxsm_pool_canceled_acquires_total{shard_id, shard_name, role};
//   - pgxsm_pool_new_connections_total{shard_id, shard_name, role};
//   - pgxsm_pool_max_lifetime_destroyed_connections_total{shard_id, shard_name, role};
//   - pgxsm_pool_max_idle_destroyed_connections_total{shard_id, shard_name, role}.
type PoolCollector struct {
	source StatsProvider

	connections       *prometheus.Desc
	acquires          *prometheus.Desc
	acquireDuration   *prometheus.Desc
	emptyAcquires     *prometheus.Desc
	canceledAcquires  *prometheus.Desc
	newConnections    *prometheus.Desc
	lifetimeDestroyed *prometheus.Desc
	idleDestroyed     *prometheus.Desc
}

// NewPoolCollector создаёт коллектор статистики пулов. Коллектор не
// регистрируется автоматически; используйте RegisterPoolCollector или
// зарегистрируйте его через prometheus.Registerer.
func NewPoolCollector(source StatsProvider, opts ...Option) *PoolCollector {
	cfg := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	labels := []string{"shard_id", "shard_name", "role"}
	ns := cfg.namespace
	desc := func(name, help string, variableLabels []string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(ns, "", name), help, variableLabels, nil)
	}

	return &PoolCollector{
		source: source,
		connections: desc(
			"pool_connections",
			"Current pgxsm pool connection counts by state.",
			append(append([]string(nil), labels...), "state"),
		),
		acquires: desc(
			"pool_acquires_total",
			"Total number of successful acquires from pgxsm pools.",
			labels,
		),
		acquireDuration: desc(
			"pool_acquire_duration_seconds_total",
			"Total time spent acquiring connections from pgxsm pools in seconds.",
			labels,
		),
		emptyAcquires: desc(
			"pool_empty_acquires_total",
			"Total number of acquires that had to wait for a pgxsm pool connection.",
			labels,
		),
		canceledAcquires: desc(
			"pool_canceled_acquires_total",
			"Total number of canceled acquires from pgxsm pools.",
			labels,
		),
		newConnections: desc(
			"pool_new_connections_total",
			"Total number of new connections opened in pgxsm pools.",
			labels,
		),
		lifetimeDestroyed: desc(
			"pool_max_lifetime_destroyed_connections_total",
			"Total number of pgxsm pool connections destroyed due to max lifetime.",
			labels,
		),
		idleDestroyed: desc(
			"pool_max_idle_destroyed_connections_total",
			"Total number of pgxsm pool connections destroyed due to max idle time.",
			labels,
		),
	}
}

// RegisterPoolCollector создаёт PoolCollector и регистрирует его в reg.
// Если reg == nil, используется prometheus.DefaultRegisterer.
func RegisterPoolCollector(reg prometheus.Registerer, source StatsProvider, opts ...Option) error {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	if err := reg.Register(NewPoolCollector(source, opts...)); err != nil {
		return fmt.Errorf("register pgxsm prometheus pool collector: %w", err)
	}
	return nil
}

// Describe реализует prometheus.Collector.
func (c *PoolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		c.connections,
		c.acquires,
		c.acquireDuration,
		c.emptyAcquires,
		c.canceledAcquires,
		c.newConnections,
		c.lifetimeDestroyed,
		c.idleDestroyed,
	} {
		ch <- d
	}
}

// Collect реализует prometheus.Collector.
func (c *PoolCollector) Collect(ch chan<- prometheus.Metric) {
	if c.source == nil {
		return
	}

	for _, role := range clusterRoles {
		stats := c.source.StatsForRole(role)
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

			shardID := id.String()
			shardName := shardID
			if name, err := c.source.ShardName(id); err == nil && name != "" {
				shardName = name
			}
			labels := []string{shardID, shardName, role.String()}

			for _, state := range []struct {
				name  string
				value float64
			}{
				{name: "total", value: float64(stat.TotalConns())},
				{name: "idle", value: float64(stat.IdleConns())},
				{name: "acquired", value: float64(stat.AcquiredConns())},
				{name: "constructing", value: float64(stat.ConstructingConns())},
				{name: "max", value: float64(stat.MaxConns())},
			} {
				ch <- prometheus.MustNewConstMetric(
					c.connections,
					prometheus.GaugeValue,
					state.value,
					appendCopy(labels, state.name)...,
				)
			}

			ch <- prometheus.MustNewConstMetric(c.acquires, prometheus.CounterValue, float64(stat.AcquireCount()), labels...)
			ch <- prometheus.MustNewConstMetric(
				c.acquireDuration,
				prometheus.CounterValue,
				stat.AcquireDuration().Seconds(),
				labels...,
			)
			ch <- prometheus.MustNewConstMetric(
				c.emptyAcquires,
				prometheus.CounterValue,
				float64(stat.EmptyAcquireCount()),
				labels...,
			)
			ch <- prometheus.MustNewConstMetric(
				c.canceledAcquires,
				prometheus.CounterValue,
				float64(stat.CanceledAcquireCount()),
				labels...,
			)
			ch <- prometheus.MustNewConstMetric(
				c.newConnections,
				prometheus.CounterValue,
				float64(stat.NewConnsCount()),
				labels...,
			)
			ch <- prometheus.MustNewConstMetric(
				c.lifetimeDestroyed,
				prometheus.CounterValue,
				float64(stat.MaxLifetimeDestroyCount()),
				labels...,
			)
			ch <- prometheus.MustNewConstMetric(
				c.idleDestroyed,
				prometheus.CounterValue,
				float64(stat.MaxIdleDestroyCount()),
				labels...,
			)
		}
	}
}
