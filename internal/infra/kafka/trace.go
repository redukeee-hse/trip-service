// Package kafka — клиент брокера Redpanda/Kafka на базе franz-go:
// публикация событий, отправка в DLQ и проброс W3C TraceContext через заголовки.
package kafka

import (
	"context"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
)

// headerCarrier адаптирует срез заголовков Kafka к propagation.TextMapCarrier
// из OpenTelemetry (для сквозного проброса W3C traceparent).
type headerCarrier struct {
	headers *[]kgo.RecordHeader
}

func (c headerCarrier) Get(key string) string {
	for _, h := range *c.headers {
		if strings.EqualFold(h.Key, key) {
			return string(h.Value)
		}
	}
	return ""
}

func (c headerCarrier) Set(key, val string) {
	for i := range *c.headers {
		if strings.EqualFold((*c.headers)[i].Key, key) {
			(*c.headers)[i].Value = []byte(val)
			return
		}
	}
	*c.headers = append(*c.headers, kgo.RecordHeader{Key: key, Value: []byte(val)})
}

func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(*c.headers))
	for _, h := range *c.headers {
		keys = append(keys, h.Key)
	}
	return keys
}

// InjectTrace записывает текущий W3C traceparent из ctx в заголовки записи Kafka.
func InjectTrace(ctx context.Context, prop propagation.TextMapPropagator, headers *[]kgo.RecordHeader) {
	if prop == nil {
		return
	}
	prop.Inject(ctx, headerCarrier{headers: headers})
}

// ExtractTrace извлекает W3C traceparent из заголовков записи Kafka в ctx.
func ExtractTrace(ctx context.Context, prop propagation.TextMapPropagator, headers []kgo.RecordHeader) context.Context {
	if prop == nil {
		return ctx
	}
	return prop.Extract(ctx, headerCarrier{headers: &headers})
}
