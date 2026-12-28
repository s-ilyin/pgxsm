package pgxsm_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

// --- Тесты PoolOption ---

func TestPoolOptions(t *testing.T) {
	t.Parallel()

	t.Run("WithPoolMaxConns", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		pgxsm.WithPoolMaxConns(10)(cfg)
		require.Equal(t, int32(10), cfg.MaxConns)

		// отрицательное значение не меняет конфиг
		pgxsm.WithPoolMaxConns(-1)(cfg)
		require.Equal(t, int32(10), cfg.MaxConns)
	})

	t.Run("WithPoolMinConns", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		pgxsm.WithPoolMinConns(5)(cfg)
		require.Equal(t, int32(5), cfg.MinConns)

		// ноль допустим
		pgxsm.WithPoolMinConns(0)(cfg)
		require.Equal(t, int32(0), cfg.MinConns)

		// отрицательное значение игнорируется
		pgxsm.WithPoolMinConns(-5)(cfg)
		require.Equal(t, int32(0), cfg.MinConns)
	})

	t.Run("WithPoolMaxConnIdleTime", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		dur := 5 * time.Minute
		pgxsm.WithPoolMaxConnIdleTime(dur)(cfg)
		require.Equal(t, dur, cfg.MaxConnIdleTime)

		// отрицательное значение игнорируется
		pgxsm.WithPoolMaxConnIdleTime(-time.Second)(cfg)
		require.Equal(t, dur, cfg.MaxConnIdleTime)
	})

	t.Run("WithPoolHealthCheckPeriod", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		dur := 30 * time.Second
		pgxsm.WithPoolHealthCheckPeriod(dur)(cfg)
		require.Equal(t, dur, cfg.HealthCheckPeriod)
	})

	t.Run("WithPoolMaxConnLifetime", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		dur := 1 * time.Hour
		pgxsm.WithPoolMaxConnLifetime(dur)(cfg)
		require.Equal(t, dur, cfg.MaxConnLifetime)
	})

	t.Run("WithPoolConnConfig", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		called := false
		pgxsm.WithPoolConnConfig(func(c *pgxpool.Config) {
			called = true
			c.MaxConns = 99
		})(cfg)

		require.True(t, called)
		require.Equal(t, int32(99), cfg.MaxConns)
	})

	t.Run("WithPoolTracer sets pgx tracer", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		tracer := &poolTestTracer{}
		pgxsm.WithPoolTracer(tracer)(cfg)
		require.Same(t, tracer, cfg.ConnConfig.Tracer)
	})
}

type poolTestTracer struct{}

func (t *poolTestTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (t *poolTestTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// --- Тесты newPool (требуют реальную БД) ---

func TestNewPool(t *testing.T) {
	t.Parallel()

	t.Run("fails on invalid DSN", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{
			Shards: []pgxsm.ShardSpec{
				{ID: 0, Name: "shard-1", MasterDSN: "invalid-dsn://%%%"},
			},
		}

		pool, err := pgxsm.New(context.Background(), cfg)
		require.Error(t, err)
		require.Nil(t, pool)
		require.Contains(t, err.Error(), "failed to parse DSN")
		require.Contains(t, err.Error(), "shard-1")
	})

	t.Run("fails on unreachable shard", func(t *testing.T) {
		t.Parallel()
		cfg := pgxsm.Config{
			Shards: []pgxsm.ShardSpec{
				{ID: 0, Name: "shard-1", MasterDSN: "postgres://user@localhost:1/db"},
			},
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		pool, err := pgxsm.New(ctx, cfg)
		require.Error(t, err)
		require.Nil(t, pool)
	})
}
