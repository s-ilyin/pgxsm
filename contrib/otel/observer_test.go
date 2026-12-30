package otelpgxsm_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	otelpgxsm "github.com/s-ilyin/pgxsm/contrib/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type testTelemetry struct {
	reader *sdkmetric.ManualReader
	spans  *tracetest.SpanRecorder
	meter  metric.Meter
	tracer trace.Tracer
}

func newTestTelemetry(t *testing.T) *testTelemetry {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(context.Background())
	})

	spans := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	t.Cleanup(func() {
		_ = tracerProvider.Shutdown(context.Background())
	})

	return &testTelemetry{
		reader: reader,
		spans:  spans,
		meter:  meterProvider.Meter("test"),
		tracer: tracerProvider.Tracer("test"),
	}
}

func (tt *testTelemetry) collect(t *testing.T) map[string]metricdata.Metrics {
	t.Helper()

	var rm metricdata.ResourceMetrics
	if err := tt.reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	out := make(map[string]metricdata.Metrics)
	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			out[metric.Name] = metric
		}
	}
	return out
}

func TestObserverSuccess(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
	obs, err := otelpgxsm.NewObserver(tt.tracer, tt.meter)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	info := pgxsm.OperationInfo{
		Operation: pgxsm.OpQuery,
		ShardID:   1,
		ShardName: "shard-2",
		Role:      pgxsm.RoleSync,
	}
	ctx, finish := obs.StartOperation(context.Background(), info)
	if ctx == nil {
		t.Fatal("StartOperation returned nil context")
	}

	base := map[string]any{
		"db.system.name":    "postgresql",
		"db.operation.name": "query",
		"pgxsm.shard.id":    "1",
		"pgxsm.shard.name":  "shard-2",
		"pgxsm.role":        "sync",
	}

	if got := sumValue(t, tt.collect(t), "pgxsm.operations.in_flight", base); got != 1 {
		t.Fatalf("in-flight before finish = %v, want 1", got)
	}

	finish(nil)
	finish(nil) // повторный вызов не должен задваивать метрики

	metrics := tt.collect(t)
	if got := sumValue(t, metrics, "pgxsm.operations.in_flight", base); got != 0 {
		t.Fatalf("in-flight after finish = %v, want 0", got)
	}

	okAttrs := cloneAttrs(base)
	okAttrs["outcome"] = "ok"
	if got := sumValue(t, metrics, "pgxsm.operations", okAttrs); got != 1 {
		t.Fatalf("operations = %v, want 1", got)
	}

	hist := floatHistogramPoint(t, metrics, "pgxsm.operation.duration", base)
	if hist.Count != 1 {
		t.Fatalf("duration count = %d, want 1", hist.Count)
	}

	if _, ok := metrics["pgxsm.operation.errors"]; ok {
		t.Fatal("errors metric unexpectedly present")
	}

	ended := tt.spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	span := ended[0]
	if span.Name() != "pgxsm.query" {
		t.Fatalf("span name = %q, want pgxsm.query", span.Name())
	}
	if span.SpanKind() != trace.SpanKindClient {
		t.Fatalf("span kind = %v, want client", span.SpanKind())
	}
	assertSpanAttrs(t, span.Attributes(), map[string]string{
		"db.system.name":    "postgresql",
		"db.operation.name": "query",
		"pgxsm.shard.id":    "1",
		"pgxsm.shard.name":  "shard-2",
		"pgxsm.role":        "sync",
	})
}

func TestObserverError(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
	obs, err := otelpgxsm.NewObserver(tt.tracer, tt.meter, otelpgxsm.WithSQLStateAttribute(true))
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	pgErr := fmt.Errorf("insert failed: %w", &pgconn.PgError{Code: "23505"})
	info := pgxsm.OperationInfo{
		Operation: pgxsm.OpExec,
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleMaster,
	}
	_, finish := obs.StartOperation(context.Background(), info)
	finish(pgErr)

	metrics := tt.collect(t)
	base := map[string]any{
		"db.system.name":    "postgresql",
		"db.operation.name": "exec",
		"pgxsm.shard.id":    "0",
		"pgxsm.shard.name":  "shard-1",
		"pgxsm.role":        "master",
	}
	errAttrs := cloneAttrs(base)
	errAttrs["outcome"] = "error"
	if got := sumValue(t, metrics, "pgxsm.operations", errAttrs); got != 1 {
		t.Fatalf("operations error = %v, want 1", got)
	}

	errorAttrs := cloneAttrs(base)
	errorAttrs["error_kind"] = "permanent"
	errorAttrs["sqlstate"] = "23505"
	if got := sumValue(t, metrics, "pgxsm.operation.errors", errorAttrs); got != 1 {
		t.Fatalf("operation.errors = %v, want 1", got)
	}

	ended := tt.spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	span := ended[0]
	if span.Status().Code != codes.Error {
		t.Fatalf("span status code = %v, want Error", span.Status().Code)
	}
	if span.Status().Description != "permanent" {
		t.Fatalf("span status description = %q, want permanent", span.Status().Description)
	}
	events := span.Events()
	if len(events) == 0 || events[0].Name != "exception" {
		t.Fatalf("span events = %v, want exception event", events)
	}
}

func TestObserverErrorWithoutSQLStateAttribute(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
	obs, err := otelpgxsm.NewObserver(tt.tracer, tt.meter)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	info := pgxsm.OperationInfo{
		Operation: pgxsm.OpQueryRow,
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleMaster,
	}
	_, finish := obs.StartOperation(context.Background(), info)
	finish(context.DeadlineExceeded)

	metrics := tt.collect(t)
	errorAttrs := map[string]any{
		"db.system.name":    "postgresql",
		"db.operation.name": "query_row",
		"pgxsm.shard.id":    "0",
		"pgxsm.shard.name":  "shard-1",
		"pgxsm.role":        "master",
		"error_kind":        "timeout",
	}
	if got := sumValue(t, metrics, "pgxsm.operation.errors", errorAttrs); got != 1 {
		t.Fatalf("operation.errors timeout = %v, want 1", got)
	}
}

func TestObserverBatchSizeAndSpanKind(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
	obs, err := otelpgxsm.NewObserver(tt.tracer, tt.meter, otelpgxsm.WithSpanKind(trace.SpanKindServer))
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	info := pgxsm.OperationInfo{
		Operation: pgxsm.OpBatch,
		ShardID:   2,
		ShardName: "shard-3",
		Role:      pgxsm.RoleAsync,
		BatchSize: 3,
	}
	_, finish := obs.StartOperation(context.Background(), info)
	finish(nil)

	metrics := tt.collect(t)
	attrs := map[string]any{
		"db.system.name":    "postgresql",
		"db.operation.name": "batch",
		"pgxsm.shard.id":    "2",
		"pgxsm.shard.name":  "shard-3",
		"pgxsm.role":        "async",
	}
	count, sum := intHistogramPoint(t, metrics, "pgxsm.batch.size", attrs)
	if count != 1 {
		t.Fatalf("batch.size count = %d, want 1", count)
	}
	if sum != 3 {
		t.Fatalf("batch.size sum = %v, want 3", sum)
	}

	ended := tt.spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	span := ended[0]
	if span.Name() != "pgxsm.batch" {
		t.Fatalf("span name = %q, want pgxsm.batch", span.Name())
	}
	if span.SpanKind() != trace.SpanKindServer {
		t.Fatalf("span kind = %v, want server", span.SpanKind())
	}
	assertSpanAttrs(t, span.Attributes(), map[string]string{
		"db.system.name":    "postgresql",
		"db.operation.name": "batch",
		"pgxsm.shard.id":    "2",
		"pgxsm.shard.name":  "shard-3",
		"pgxsm.role":        "async",
		"pgxsm.batch.size":  "3",
	})
}

func TestObserverNilContextAndGlobalFallback(t *testing.T) {
	t.Parallel()

	obs, err := otelpgxsm.NewObserver(nil, nil)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	info := pgxsm.OperationInfo{
		Operation: pgxsm.OpPing,
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleMaster,
	}
	// nil context не должен приводить к панике.
	var nilCtx context.Context
	ctx, finish := obs.StartOperation(nilCtx, info)
	if ctx == nil {
		t.Fatal("StartOperation returned nil context")
	}
	finish(errors.New("boom"))
}

func cloneAttrs(in map[string]any) map[string]any {
	out := make(map[string]any, len(in)+2)
	maps.Copy(out, in)
	return out
}

func metricValues(attrs attribute.Set, want map[string]any) bool {
	if attrs.Len() != len(want) {
		return false
	}
	for key, value := range want {
		got, ok := attrs.Value(attribute.Key(key))
		if !ok {
			return false
		}
		switch v := value.(type) {
		case string:
			if got.AsString() != v {
				return false
			}
		case int64:
			if got.AsInt64() != v {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func sumValue(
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
	sum, ok := metricValue.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("metric %q is %T, want Sum[int64]", name, metricValue.Data)
	}
	for _, point := range sum.DataPoints {
		if metricValues(point.Attributes, want) {
			return point.Value
		}
	}
	t.Fatalf("metric %q with attributes %v not found in %v", name, want, sum)
	return 0
}

func floatHistogramPoint(
	t *testing.T,
	metrics map[string]metricdata.Metrics,
	name string,
	want map[string]any,
) metricdata.HistogramDataPoint[float64] {
	t.Helper()

	metricValue, ok := metrics[name]
	if !ok {
		t.Fatalf("metric %q not found in %v", name, metrics)
	}
	histogram, ok := metricValue.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("metric %q is %T, want Histogram[float64]", name, metricValue.Data)
	}
	for _, point := range histogram.DataPoints {
		if metricValues(point.Attributes, want) {
			return point
		}
	}
	t.Fatalf("metric %q with attributes %v not found in %v", name, want, histogram)
	return metricdata.HistogramDataPoint[float64]{}
}

func intHistogramPoint(
	t *testing.T,
	metrics map[string]metricdata.Metrics,
	name string,
	want map[string]any,
) (uint64, float64) {
	t.Helper()

	metricValue, ok := metrics[name]
	if !ok {
		t.Fatalf("metric %q not found in %v", name, metrics)
	}
	histogram, ok := metricValue.Data.(metricdata.Histogram[int64])
	if !ok {
		t.Fatalf("metric %q is %T, want Histogram[int64]", name, metricValue.Data)
	}
	for _, point := range histogram.DataPoints {
		if metricValues(point.Attributes, want) {
			return point.Count, float64(point.Sum)
		}
	}
	t.Fatalf("metric %q with attributes %v not found in %v", name, want, histogram)
	return 0, 0
}

func assertSpanAttrs(t *testing.T, got []attribute.KeyValue, want map[string]string) {
	t.Helper()

	values := make(map[string]string, len(got))
	for _, kv := range got {
		values[string(kv.Key)] = kv.Value.String()
	}
	for key, wantValue := range want {
		if values[key] != wantValue {
			t.Fatalf("span attribute %s = %q, want %q (all: %v)", key, values[key], wantValue, values)
		}
	}
}
