package prometheus

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/s-ilyin/pgxsm"
)

// Observer реализует pgxsm.Observer и записывает Prometheus-метрики операций.
//
// Метрики:
//   - pgxsm_operations_total{operation, shard_id, shard_name, role, outcome};
//   - pgxsm_operation_errors_total{operation, shard_id, shard_name, role, error_kind[, sqlstate]};
//   - pgxsm_operation_duration_seconds{operation, shard_id, shard_name, role};
//   - pgxsm_operations_in_flight{operation, shard_id, shard_name, role};
//   - pgxsm_batch_size{operation, shard_id, shard_name, role} (только OpBatch).
//
// Для QueryRow и SendBatch длительность включает время до Scan/Close, что
// соответствует контракту pgxsm.Observer.
type Observer struct {
	operationsTotal      *prometheus.CounterVec
	operationErrorsTotal *prometheus.CounterVec
	operationDuration    *prometheus.HistogramVec
	operationsInFlight   *prometheus.GaugeVec
	batchSize            *prometheus.HistogramVec
	sqlStateLabel        bool
}

var _ pgxsm.Observer = (*Observer)(nil)

// NewObserver создаёт Observer, регистрирует его метрики в reg и возвращает
// готовый pgxsm.Observer. Если reg == nil, используется
// prometheus.DefaultRegisterer.
func NewObserver(reg prometheus.Registerer, opts ...Option) (*Observer, error) {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}

	cfg := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	baseLabels := []string{"operation", "shard_id", "shard_name", "role"}
	errorLabels := append(append([]string(nil), baseLabels...), "error_kind")
	if cfg.sqlStateLabel {
		errorLabels = append(errorLabels, "sqlstate")
	}

	observer := &Observer{
		operationsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "operations_total",
			Help:      "Total number of pgxsm operations.",
		}, append(append([]string(nil), baseLabels...), "outcome")),
		operationErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "operation_errors_total",
			Help:      "Total number of failed pgxsm operations by error kind.",
		}, errorLabels),
		operationDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "operation_duration_seconds",
			Help:      "Duration of pgxsm operations in seconds.",
			Buckets:   cfg.durationBuckets,
		}, baseLabels),
		operationsInFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: cfg.namespace,
			Name:      "operations_in_flight",
			Help:      "Number of pgxsm operations currently in flight.",
		}, baseLabels),
		batchSize: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "batch_size",
			Help:      "Number of queries in pgxsm batch operations.",
			Buckets:   cfg.batchBuckets,
		}, baseLabels),
		sqlStateLabel: cfg.sqlStateLabel,
	}

	collectors := []prometheus.Collector{
		observer.operationsTotal,
		observer.operationErrorsTotal,
		observer.operationDuration,
		observer.operationsInFlight,
		observer.batchSize,
	}
	for i, collector := range collectors {
		if err := reg.Register(collector); err != nil {
			for _, registered := range collectors[:i] {
				reg.Unregister(registered)
			}
			return nil, fmt.Errorf("register pgxsm prometheus metrics: %w", err)
		}
	}

	return observer, nil
}

// StartOperation реализует pgxsm.Observer.
func (o *Observer) StartOperation(
	ctx context.Context,
	info pgxsm.OperationInfo,
) (context.Context, func(error)) {
	labels := operationLabels(info)
	startedAt := time.Now()
	o.operationsInFlight.WithLabelValues(labels...).Inc()

	var once sync.Once
	return ctx, func(err error) {
		once.Do(func() {
			o.finishOperation(info, labels, startedAt, err)
		})
	}
}

func (o *Observer) finishOperation(
	info pgxsm.OperationInfo,
	labels []string,
	startedAt time.Time,
	err error,
) {
	o.operationsInFlight.WithLabelValues(labels...).Dec()
	o.operationDuration.WithLabelValues(labels...).Observe(time.Since(startedAt).Seconds())

	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	o.operationsTotal.WithLabelValues(appendCopy(labels, outcome)...).Inc()

	if err != nil {
		kind := pgxsm.ClassifyError(err).String()
		if o.sqlStateLabel {
			state := pgxsm.SQLState(err)
			if state == "" {
				state = "none"
			}
			o.operationErrorsTotal.
				WithLabelValues(appendCopy(labels, kind, state)...).
				Inc()
		} else {
			o.operationErrorsTotal.
				WithLabelValues(appendCopy(labels, kind)...).
				Inc()
		}
	}

	if info.Operation == pgxsm.OpBatch {
		o.batchSize.WithLabelValues(labels...).Observe(float64(info.BatchSize))
	}
}

func operationLabels(info pgxsm.OperationInfo) []string {
	return []string{
		string(info.Operation),
		info.ShardID.String(),
		info.ShardName,
		info.Role.String(),
	}
}

func appendCopy(labels []string, extra ...string) []string {
	out := make([]string, 0, len(labels)+len(extra))
	out = append(out, labels...)
	out = append(out, extra...)
	return out
}
