package otelpgxsm

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/s-ilyin/pgxsm"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Observer реализует pgxsm.Observer и записывает OTel span'ы и метрики операций.
//
// Span'ы:
//   - имя "pgxsm.<operation>";
//   - атрибуты db.system.name, db.operation.name, pgxsm.shard.id,
//     pgxsm.shard.name, pgxsm.role, pgxsm.batch.size (для OpBatch);
//   - при ошибке span получает статус Error, kind ошибки в описании статуса и
//     событие exception через RecordError.
//
// Метрики:
//   - pgxsm.operations{operation, shard_id, shard_name, role, outcome};
//   - pgxsm.operation.errors{operation, shard_id, shard_name, role, error_kind[, sqlstate]};
//   - pgxsm.operation.duration (histogram, unit s);
//   - pgxsm.operations.in_flight (up/down counter);
//   - pgxsm.batch.size (histogram, только OpBatch).
//
// Для QueryRow и SendBatch длительность включает время до Scan/Close, что
// соответствует контракту pgxsm.Observer.
type Observer struct {
	tracer             trace.Tracer
	operations         metric.Int64Counter
	operationErrors    metric.Int64Counter
	operationDuration  metric.Float64Histogram
	operationsInFlight metric.Int64UpDownCounter
	batchSize          metric.Int64Histogram
	spanKind           trace.SpanKind
	sqlStateAttribute  bool
}

var _ pgxsm.Observer = (*Observer)(nil)

// NewObserver создаёт Observer поверх tracer и meter. Если tracer == nil,
// используется tracer из глобального TracerProvider; если meter == nil —
// meter из глобального MeterProvider.
func NewObserver(tracer trace.Tracer, meter metric.Meter, opts ...Option) (*Observer, error) {
	cfg := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if tracer == nil {
		tracer = otel.GetTracerProvider().Tracer(cfg.instrumentationName)
	}
	if meter == nil {
		meter = otel.GetMeterProvider().Meter(cfg.instrumentationName)
	}

	operations, err := meter.Int64Counter(
		"pgxsm.operations",
		metric.WithDescription("Total number of pgxsm operations."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.operations counter: %w", err)
	}
	operationErrors, err := meter.Int64Counter(
		"pgxsm.operation.errors",
		metric.WithDescription("Total number of failed pgxsm operations by error kind."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.operation.errors counter: %w", err)
	}
	operationDuration, err := meter.Float64Histogram(
		"pgxsm.operation.duration",
		metric.WithDescription("Duration of pgxsm operations."),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.operation.duration histogram: %w", err)
	}
	operationsInFlight, err := meter.Int64UpDownCounter(
		"pgxsm.operations.in_flight",
		metric.WithDescription("Number of pgxsm operations currently in flight."),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.operations.in_flight counter: %w", err)
	}
	batchSize, err := meter.Int64Histogram(
		"pgxsm.batch.size",
		metric.WithDescription("Number of queries in pgxsm batch operations."),
		metric.WithUnit("{query}"),
	)
	if err != nil {
		return nil, fmt.Errorf("create pgxsm.batch.size histogram: %w", err)
	}

	return &Observer{
		tracer:             tracer,
		operations:         operations,
		operationErrors:    operationErrors,
		operationDuration:  operationDuration,
		operationsInFlight: operationsInFlight,
		batchSize:          batchSize,
		spanKind:           cfg.spanKind,
		sqlStateAttribute:  cfg.sqlStateAttribute,
	}, nil
}

// StartOperation реализует pgxsm.Observer.
func (o *Observer) StartOperation(
	ctx context.Context,
	info pgxsm.OperationInfo,
) (context.Context, func(error)) {
	attrs := operationAttributes(info)
	if ctx == nil {
		ctx = context.Background()
	}

	spanAttrs := make([]attribute.KeyValue, 0, len(attrs)+1)
	spanAttrs = append(spanAttrs, attrs...)
	if info.Operation == pgxsm.OpBatch {
		spanAttrs = append(spanAttrs, attribute.Int64("pgxsm.batch.size", int64(info.BatchSize)))
	}

	ctx, span := o.tracer.Start(
		ctx,
		"pgxsm."+string(info.Operation),
		trace.WithSpanKind(o.spanKind),
		trace.WithAttributes(spanAttrs...),
	)

	startedAt := time.Now()
	o.operationsInFlight.Add(ctx, 1, metric.WithAttributes(attrs...))

	var once sync.Once
	return ctx, func(err error) {
		once.Do(func() {
			o.finishOperation(ctx, span, info, attrs, startedAt, err)
		})
	}
}

func (o *Observer) finishOperation(
	ctx context.Context,
	span trace.Span,
	info pgxsm.OperationInfo,
	attrs []attribute.KeyValue,
	startedAt time.Time,
	err error,
) {
	metricAttrs := metric.WithAttributes(attrs...)
	o.operationsInFlight.Add(ctx, -1, metricAttrs)
	o.operationDuration.Record(ctx, time.Since(startedAt).Seconds(), metricAttrs)

	outcome := "ok"
	operationsAttrs := make([]attribute.KeyValue, 0, len(attrs)+1)
	operationsAttrs = append(operationsAttrs, attrs...)
	if err != nil {
		outcome = "error"
		kind := pgxsm.ClassifyError(err)

		errorAttrs := make([]attribute.KeyValue, 0, len(attrs)+2)
		errorAttrs = append(errorAttrs, attrs...)
		errorAttrs = append(errorAttrs, attribute.String("error_kind", kind.String()))
		if o.sqlStateAttribute {
			state := pgxsm.SQLState(err)
			if state == "" {
				state = "none"
			}
			errorAttrs = append(errorAttrs, attribute.String("sqlstate", state))
		}
		o.operationErrors.Add(ctx, 1, metric.WithAttributes(errorAttrs...))

		span.RecordError(err)
		span.SetStatus(codes.Error, kind.String())
	}
	operationsAttrs = append(operationsAttrs, attribute.String("outcome", outcome))
	o.operations.Add(ctx, 1, metric.WithAttributes(operationsAttrs...))

	if info.Operation == pgxsm.OpBatch {
		o.batchSize.Record(ctx, int64(info.BatchSize), metricAttrs)
	}

	span.End()
}

func operationAttributes(info pgxsm.OperationInfo) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("db.system.name", "postgresql"),
		attribute.String("db.operation.name", string(info.Operation)),
		attribute.String("pgxsm.shard.id", info.ShardID.String()),
		attribute.String("pgxsm.shard.name", info.ShardName),
		attribute.String("pgxsm.role", info.Role.String()),
	}
}
