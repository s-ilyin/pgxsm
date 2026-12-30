// Package otelpgxsm предоставляет OpenTelemetry-адаптер наблюдаемости pgxsm.
//
// Адаптер состоит из двух независимых частей:
//   - Observer, реализующий pgxsm.Observer и создающий span'ы и метрики
//     операций;
//   - RegisterPoolMetrics, регистрирующий observable-метрики пулов через
//     StatsForRole.
//
// Пакет не добавляется в зависимости ядра pgxsm и подключается отдельным
// Go-модулем.
package otelpgxsm

import (
	"go.opentelemetry.io/otel/trace"
)

const defaultInstrumentationName = "github.com/s-ilyin/pgxsm/contrib/otel"

// options — настройки OTel-адаптера.
type options struct {
	instrumentationName string
	spanKind            trace.SpanKind
	sqlStateAttribute   bool
}

func defaultOptions() options {
	return options{
		instrumentationName: defaultInstrumentationName,
		spanKind:            trace.SpanKindClient,
	}
}

// Option настраивает OTel-адаптер.
type Option func(*options)

// WithInstrumentationName задаёт имя instrumentation scope для tracer и meter,
// которые создаются из глобальных провайдеров, если в NewObserver переданы nil.
// Пустое значение игнорируется.
func WithInstrumentationName(name string) Option {
	return func(o *options) {
		if name != "" {
			o.instrumentationName = name
		}
	}
}

// WithSpanKind задаёт trace.SpanKind для span'ов операций.
// По умолчанию используется trace.SpanKindClient.
func WithSpanKind(kind trace.SpanKind) Option {
	return func(o *options) {
		o.spanKind = kind
	}
}

// WithSQLStateAttribute добавляет атрибут sqlstate в метрику
// pgxsm.operation.errors. По умолчанию атрибут отключён, чтобы не увеличивать
// кардинальность.
func WithSQLStateAttribute(enabled bool) Option {
	return func(o *options) {
		o.sqlStateAttribute = enabled
	}
}
