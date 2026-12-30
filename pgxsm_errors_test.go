package pgxsm_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

func TestErrorKind_String(t *testing.T) {
	t.Parallel()

	tests := []struct {
		kind pgxsm.ErrorKind
		want string
	}{
		{pgxsm.ErrorKindNone, "none"},
		{pgxsm.ErrorKindRetryable, "retryable"},
		{pgxsm.ErrorKindAmbiguous, "ambiguous"},
		{pgxsm.ErrorKindPermanent, "permanent"},
		{pgxsm.ErrorKindCanceled, "canceled"},
		{pgxsm.ErrorKindTimeout, "timeout"},
		{pgxsm.ErrorKindUnknown, "unknown"},
		{pgxsm.ErrorKind(99), "unknown"},
	}
	for _, tt := range tests {
		require.Equal(t, tt.want, tt.kind.String())
	}
}

func TestClassifyError_Nil(t *testing.T) {
	t.Parallel()

	require.Equal(t, pgxsm.ErrorKindNone, pgxsm.ClassifyError(nil))
	require.False(t, pgxsm.IsRetryable(nil))
	require.Empty(t, pgxsm.SQLState(nil))
}

func TestClassifyError_PgError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		code         string
		want         pgxsm.ErrorKind
		wantRetry    bool
		wantSQLState string
	}{
		// Транзакционные конфликты и временная недоступность.
		{"40001", pgxsm.ErrorKindRetryable, true, "40001"},
		{"40P01", pgxsm.ErrorKindRetryable, true, "40P01"},
		{"55P03", pgxsm.ErrorKindRetryable, true, "55P03"},
		{"57P01", pgxsm.ErrorKindRetryable, true, "57P01"},
		{"57P02", pgxsm.ErrorKindRetryable, true, "57P02"},
		{"57P03", pgxsm.ErrorKindRetryable, true, "57P03"},
		{"53300", pgxsm.ErrorKindRetryable, true, "53300"},

		// Исход неизвестен.
		{"40003", pgxsm.ErrorKindAmbiguous, false, "40003"},
		{"08006", pgxsm.ErrorKindAmbiguous, false, "08006"},

		// Таймаут/отмена.
		{"57014", pgxsm.ErrorKindTimeout, false, "57014"},

		// Постоянные ошибки.
		{"22000", pgxsm.ErrorKindPermanent, false, "22000"},
		{"22P02", pgxsm.ErrorKindPermanent, false, "22P02"},
		{"23505", pgxsm.ErrorKindPermanent, false, "23505"},
		{"25P02", pgxsm.ErrorKindPermanent, false, "25P02"},
		{"28000", pgxsm.ErrorKindPermanent, false, "28000"},
		{"28P01", pgxsm.ErrorKindPermanent, false, "28P01"},
		{"3F000", pgxsm.ErrorKindPermanent, false, "3F000"},
		{"42601", pgxsm.ErrorKindPermanent, false, "42601"},
		{"58030", pgxsm.ErrorKindPermanent, false, "58030"},
		{"P0001", pgxsm.ErrorKindPermanent, false, "P0001"},
		{"XX000", pgxsm.ErrorKindPermanent, false, "XX000"},

		// Неизвестные коды не считаются retryable.
		{"99999", pgxsm.ErrorKindUnknown, false, "99999"},
		{"", pgxsm.ErrorKindUnknown, false, ""},
	}

	for _, tt := range tests {
		t.Run(tt.code, func(t *testing.T) {
			t.Parallel()
			err := &pgconn.PgError{Code: tt.code, Message: "test error"}
			require.Equal(t, tt.want, pgxsm.ClassifyError(err))
			require.Equal(t, tt.wantRetry, pgxsm.IsRetryable(err))
			require.Equal(t, tt.wantSQLState, pgxsm.SQLState(err))
		})
	}
}

func TestClassifyError_Wrapped(t *testing.T) {
	t.Parallel()

	pgErr := &pgconn.PgError{Code: "40P01", Message: "deadlock"}
	err := fmt.Errorf("shard-1: %w", fmt.Errorf("batch: %w", pgErr))

	require.Equal(t, pgxsm.ErrorKindRetryable, pgxsm.ClassifyError(err))
	require.True(t, pgxsm.IsRetryable(err))
	require.Equal(t, "40P01", pgxsm.SQLState(err))
}

func TestClassifyError_ContextAndLifecycle(t *testing.T) {
	t.Parallel()

	t.Run("context canceled", func(t *testing.T) {
		t.Parallel()
		err := fmt.Errorf("query: %w", context.Canceled)
		require.Equal(t, pgxsm.ErrorKindCanceled, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
	})

	t.Run("context deadline", func(t *testing.T) {
		t.Parallel()
		err := fmt.Errorf("query: %w", context.DeadlineExceeded)
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
	})

	t.Run("client closed", func(t *testing.T) {
		t.Parallel()
		err := fmt.Errorf("shard-1: %w", pgxsm.ErrClientClosed)
		require.Equal(t, pgxsm.ErrorKindCanceled, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
	})
}

func TestClassifyError_Joined(t *testing.T) {
	t.Parallel()

	retryable1 := &pgconn.PgError{Code: "40001", Message: "serialization"}
	retryable2 := &pgconn.PgError{Code: "40P01", Message: "deadlock"}
	permanent := &pgconn.PgError{Code: "23505", Message: "duplicate"}
	ambiguous := &pgconn.PgError{Code: "40003", Message: "unknown completion"}
	timeout := &pgconn.PgError{Code: "57014", Message: "canceled"}
	unknown := errors.New("unknown error")

	tests := []struct {
		name string
		err  error
		want pgxsm.ErrorKind
	}{
		{
			name: "all retryable",
			err:  errors.Join(retryable1, retryable2),
			want: pgxsm.ErrorKindRetryable,
		},
		{
			name: "retryable and permanent",
			err:  errors.Join(retryable1, permanent),
			want: pgxsm.ErrorKindPermanent,
		},
		{
			name: "retryable and canceled",
			err:  errors.Join(retryable1, context.Canceled),
			want: pgxsm.ErrorKindCanceled,
		},
		{
			name: "retryable and ambiguous",
			err:  errors.Join(retryable1, ambiguous),
			want: pgxsm.ErrorKindAmbiguous,
		},
		{
			name: "retryable and timeout",
			err:  errors.Join(retryable1, timeout),
			want: pgxsm.ErrorKindTimeout,
		},
		{
			name: "retryable and unknown",
			err:  errors.Join(retryable1, unknown),
			want: pgxsm.ErrorKindUnknown,
		},
		{
			name: "wrapped join",
			err:  fmt.Errorf("multi-shard: %w", errors.Join(retryable1, permanent)),
			want: pgxsm.ErrorKindPermanent,
		},
		{
			name: "nested join with all retryable",
			err: errors.Join(
				fmt.Errorf("shard-1: %w", retryable1),
				errors.Join(fmt.Errorf("shard_2: %w", retryable2)),
			),
			want: pgxsm.ErrorKindRetryable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, pgxsm.ClassifyError(tt.err))
			require.Equal(t, tt.want == pgxsm.ErrorKindRetryable, pgxsm.IsRetryable(tt.err))
		})
	}
}

func TestSQLState_JoinedAndCustom(t *testing.T) {
	t.Parallel()

	t.Run("joined", func(t *testing.T) {
		t.Parallel()
		err := errors.Join(
			errors.New("not pg error"),
			&pgconn.PgError{Code: "23505"},
		)
		require.Equal(t, "23505", pgxsm.SQLState(err))
	})

	t.Run("no pg error", func(t *testing.T) {
		t.Parallel()
		require.Empty(t, pgxsm.SQLState(errors.New("plain error")))
	})

	t.Run("custom SQLState error", func(t *testing.T) {
		t.Parallel()
		err := fakeSQLStateError{code: "40001"}
		require.Equal(t, "40001", pgxsm.SQLState(err))
		require.Equal(t, pgxsm.ErrorKindRetryable, pgxsm.ClassifyError(err))
	})
}

func TestClassifyError_SafeToRetry(t *testing.T) {
	t.Parallel()

	t.Run("safe marker true", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeError{safe: true}
		require.Equal(t, pgxsm.ErrorKindRetryable, pgxsm.ClassifyError(err))
		require.True(t, pgxsm.IsRetryable(err))
	})

	t.Run("safe marker false", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeError{safe: false}
		require.Equal(t, pgxsm.ErrorKindUnknown, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
	})

	t.Run("wrapped safe marker true overrides unknown child", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeWrapperError{
			safe:  true,
			inner: errors.New("system error"),
		}
		require.Equal(t, pgxsm.ErrorKindRetryable, pgxsm.ClassifyError(err))
		require.True(t, pgxsm.IsRetryable(err))
	})

	t.Run("safe marker true does not hide canceled context", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeWrapperError{
			safe:  true,
			inner: context.Canceled,
		}
		require.Equal(t, pgxsm.ErrorKindCanceled, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
	})

	t.Run("safe marker false does not hide retryable pg error", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeWrapperError{
			safe:  false,
			inner: &pgconn.PgError{Code: "40001"},
		}
		require.Equal(t, pgxsm.ErrorKindRetryable, pgxsm.ClassifyError(err))
		require.True(t, pgxsm.IsRetryable(err))
	})
}

func TestClassifyError_TimeoutAndConfigErrors(t *testing.T) {
	t.Parallel()

	t.Run("net timeout", func(t *testing.T) {
		t.Parallel()
		err := fmt.Errorf("write: %w", fakeTimeoutError{})
		require.Equal(t, pgxsm.ErrorKindTimeout, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
	})

	t.Run("parse config error", func(t *testing.T) {
		t.Parallel()
		_, err := pgconn.ParseConfig("postgres://user@localhost:5432/db?sslmode=invalid")
		require.Error(t, err)
		require.ErrorAs(t, err, new(*pgconn.ParseConfigError))
		require.Equal(t, pgxsm.ErrorKindPermanent, pgxsm.ClassifyError(err))
		require.False(t, pgxsm.IsRetryable(err))
	})
}

type fakeSQLStateError struct {
	code string
}

func (e fakeSQLStateError) Error() string    { return "fake sql state error" }
func (e fakeSQLStateError) SQLState() string { return e.code }

type fakeSafeError struct {
	safe bool
}

func (e fakeSafeError) Error() string     { return "fake safe error" }
func (e fakeSafeError) SafeToRetry() bool { return e.safe }

type fakeSafeWrapperError struct {
	inner error
	safe  bool
}

func (e fakeSafeWrapperError) Error() string     { return "fake safe wrapper" }
func (e fakeSafeWrapperError) Unwrap() error     { return e.inner }
func (e fakeSafeWrapperError) SafeToRetry() bool { return e.safe }

type fakeTimeoutError struct{}

func (fakeTimeoutError) Error() string   { return "fake timeout" }
func (fakeTimeoutError) Timeout() bool   { return true }
func (fakeTimeoutError) Temporary() bool { return true }
