// Package prometheus предоставляет Prometheus-адаптер наблюдаемости pgxsm.
//
// Адаптер состоит из двух независимых частей:
//   - Observer, реализующий pgxsm.Observer и собирающий метрики операций;
//   - PoolCollector, читающий статистику пулов через StatsForRole.
//
// Пакет не добавляется в зависимости ядра pgxsm и подключается отдельным
// Go-модулем.
package prometheus

import (
	"slices"

	"github.com/prometheus/client_golang/prometheus"
)

const defaultNamespace = "pgxsm"

// defaultBatchSizeBuckets — корзины гистограммы размера батча по умолчанию.
var defaultBatchSizeBuckets = []float64{1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024}

// options — общие настройки Observer и PoolCollector.
type options struct {
	namespace       string
	durationBuckets []float64
	batchBuckets    []float64
	sqlStateLabel   bool
}

func defaultOptions() options {
	return options{
		namespace:       defaultNamespace,
		durationBuckets: append([]float64(nil), prometheus.DefBuckets...),
		batchBuckets:    append([]float64(nil), defaultBatchSizeBuckets...),
	}
}

// Option настраивает Prometheus-адаптер.
type Option func(*options)

// WithNamespace задаёт префикс имён метрик. По умолчанию используется "pgxsm".
// Пустое значение игнорируется.
func WithNamespace(namespace string) Option {
	return func(o *options) {
		if namespace != "" {
			o.namespace = namespace
		}
	}
}

// WithDurationBuckets задаёт корзины гистограммы длительности операций в секундах.
// Пустой список игнорируется.
func WithDurationBuckets(buckets []float64) Option {
	return func(o *options) {
		if len(buckets) > 0 {
			o.durationBuckets = append([]float64(nil), buckets...)
			slices.Sort(o.durationBuckets)
		}
	}
}

// WithBatchSizeBuckets задаёт корзины гистограммы размера батча.
// Пустой список игнорируется.
func WithBatchSizeBuckets(buckets []float64) Option {
	return func(o *options) {
		if len(buckets) > 0 {
			o.batchBuckets = append([]float64(nil), buckets...)
			slices.Sort(o.batchBuckets)
		}
	}
}

// WithSQLStateLabel добавляет метку sqlstate в pgxsm_operation_errors_total.
// По умолчанию метка отключена, чтобы не увеличивать кардинальность.
func WithSQLStateLabel(enabled bool) Option {
	return func(o *options) {
		o.sqlStateLabel = enabled
	}
}
