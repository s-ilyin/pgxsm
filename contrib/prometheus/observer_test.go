package prometheus_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/s-ilyin/pgxsm"
	pgxsmprom "github.com/s-ilyin/pgxsm/contrib/prometheus"
)

func TestObserverRecordsSuccess(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := pgxsmprom.NewObserver(reg,
		pgxsmprom.WithDurationBuckets([]float64{0.001, 1}),
		pgxsmprom.WithBatchSizeBuckets([]float64{1, 5}),
	)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	info := pgxsm.OperationInfo{
		Operation: pgxsm.OpExec,
		ShardID:   1,
		ShardName: "shard-2",
		Role:      pgxsm.RoleSync,
	}
	ctx, finish := obs.StartOperation(context.Background(), info)
	if ctx == nil {
		t.Fatal("StartOperation returned nil context")
	}

	base := map[string]string{
		"operation":  "exec",
		"shard_id":   "1",
		"shard_name": "shard-2",
		"role":       "sync",
	}
	inFlight := cloneLabels(base)
	if got := gaugeValue(t, reg, "pgxsm_operations_in_flight", inFlight); got != 1 {
		t.Fatalf("in-flight before finish = %v, want 1", got)
	}

	finish(nil)
	finish(nil) // повторный вызов не должен задваивать метрики

	if got := gaugeValue(t, reg, "pgxsm_operations_in_flight", inFlight); got != 0 {
		t.Fatalf("in-flight after finish = %v, want 0", got)
	}

	okLabels := cloneLabels(base)
	okLabels["outcome"] = "ok"
	if got := counterValue(t, reg, "pgxsm_operations_total", okLabels); got != 1 {
		t.Fatalf("operations_total = %v, want 1", got)
	}

	hist := histogramValue(t, reg, "pgxsm_operation_duration_seconds", base)
	if got := hist.GetSampleCount(); got != 1 {
		t.Fatalf("duration sample count = %d, want 1", got)
	}
	if got := len(hist.GetBucket()); got != 2 {
		t.Fatalf("duration buckets = %d, want 2", got)
	}

	if family := findFamily(t, reg, "pgxsm_operation_errors_total"); family != nil {
		t.Fatalf("errors metric unexpectedly present: %v", family)
	}
}

func TestObserverRecordsErrorsWithSQLState(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := pgxsmprom.NewObserver(reg, pgxsmprom.WithSQLStateLabel(true))
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	pgErr := fmt.Errorf("insert failed: %w", &pgconn.PgError{Code: "23505"})
	info := pgxsm.OperationInfo{
		Operation: pgxsm.OpQuery,
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleMaster,
	}
	_, finish := obs.StartOperation(context.Background(), info)
	finish(pgErr)

	base := map[string]string{
		"operation":  "query",
		"shard_id":   "0",
		"shard_name": "shard-1",
		"role":       "master",
	}
	errorTotal := cloneLabels(base)
	errorTotal["outcome"] = "error"
	if got := counterValue(t, reg, "pgxsm_operations_total", errorTotal); got != 1 {
		t.Fatalf("operations_total error = %v, want 1", got)
	}

	errLabels := cloneLabels(base)
	errLabels["error_kind"] = "permanent"
	errLabels["sqlstate"] = "23505"
	if got := counterValue(t, reg, "pgxsm_operation_errors_total", errLabels); got != 1 {
		t.Fatalf("operation_errors_total = %v, want 1", got)
	}

	noStateInfo := pgxsm.OperationInfo{
		Operation: pgxsm.OpQueryRow,
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleMaster,
	}
	_, finish = obs.StartOperation(context.Background(), noStateInfo)
	finish(context.DeadlineExceeded)

	timeoutLabels := map[string]string{
		"operation":  "query_row",
		"shard_id":   "0",
		"shard_name": "shard-1",
		"role":       "master",
		"error_kind": "timeout",
		"sqlstate":   "none",
	}
	if got := counterValue(t, reg, "pgxsm_operation_errors_total", timeoutLabels); got != 1 {
		t.Fatalf("operation_errors_total timeout = %v, want 1", got)
	}
}

func TestObserverRecordsBatchSize(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := pgxsmprom.NewObserver(reg)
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

	hist := histogramValue(t, reg, "pgxsm_batch_size", map[string]string{
		"operation":  "batch",
		"shard_id":   "2",
		"shard_name": "shard-3",
		"role":       "async",
	})
	if got := hist.GetSampleCount(); got != 1 {
		t.Fatalf("batch_size sample count = %d, want 1", got)
	}
	if got := hist.GetSampleSum(); got != 3 {
		t.Fatalf("batch_size sum = %v, want 3", got)
	}
}

func TestObserverWithoutSQLStateLabel(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := pgxsmprom.NewObserver(reg)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	info := pgxsm.OperationInfo{
		Operation: pgxsm.OpExec,
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleMaster,
	}
	_, finish := obs.StartOperation(context.Background(), info)
	finish(errors.New("boom"))

	metric := findMetric(t, reg, "pgxsm_operation_errors_total", map[string]string{
		"operation":  "exec",
		"shard_id":   "0",
		"shard_name": "shard-1",
		"role":       "master",
		"error_kind": "unknown",
	})
	for _, label := range metric.GetLabel() {
		if label.GetName() == "sqlstate" {
			t.Fatalf("sqlstate label must be disabled by default: %v", metric.GetLabel())
		}
	}
}

func TestObserverNamespaceAndRegistration(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := pgxsmprom.NewObserver(reg, pgxsmprom.WithNamespace("custom"))
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	info := pgxsm.OperationInfo{
		Operation: pgxsm.OpExec,
		ShardID:   0,
		ShardName: "shard-1",
		Role:      pgxsm.RoleMaster,
	}
	_, finish := obs.StartOperation(context.Background(), info)
	finish(nil)

	if got := counterValue(t, reg, "custom_operations_total", map[string]string{
		"operation":  "exec",
		"shard_id":   "0",
		"shard_name": "shard-1",
		"role":       "master",
		"outcome":    "ok",
	}); got != 1 {
		t.Fatalf("custom_operations_total = %v, want 1", got)
	}

	if _, err := pgxsmprom.NewObserver(reg, pgxsmprom.WithNamespace("custom")); err == nil {
		t.Fatal("expected duplicate registration error")
	}
}

func cloneLabels(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels)+2)
	maps.Copy(out, labels)
	return out
}

func findFamily(t *testing.T, reg *prometheus.Registry, name string) *dto.MetricFamily {
	t.Helper()

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	return nil
}

func findMetric(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
	want map[string]string,
) *dto.Metric {
	t.Helper()

	family := findFamily(t, reg, name)
	if family == nil {
		t.Fatalf("metric family %q not found", name)
	}
	for _, metric := range family.GetMetric() {
		if labelsEqual(metric.GetLabel(), want) {
			return metric
		}
	}
	t.Fatalf("metric %q with labels %v not found in %v", name, want, family.GetMetric())
	return nil
}

func labelsEqual(got []*dto.LabelPair, want map[string]string) bool {
	if len(got) != len(want) {
		return false
	}
	for _, pair := range got {
		if want[pair.GetName()] != pair.GetValue() {
			return false
		}
	}
	return true
}

func counterValue(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
	want map[string]string,
) float64 {
	t.Helper()

	metric := findMetric(t, reg, name, want)
	if metric.GetCounter() == nil {
		t.Fatalf("metric %q is not a counter", name)
	}
	return metric.GetCounter().GetValue()
}

func gaugeValue(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
	want map[string]string,
) float64 {
	t.Helper()

	metric := findMetric(t, reg, name, want)
	if metric.GetGauge() == nil {
		t.Fatalf("metric %q is not a gauge", name)
	}
	return metric.GetGauge().GetValue()
}

func histogramValue(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
	want map[string]string,
) *dto.Histogram {
	t.Helper()

	metric := findMetric(t, reg, name, want)
	if metric.GetHistogram() == nil {
		t.Fatalf("metric %q is not a histogram", name)
	}
	return metric.GetHistogram()
}
