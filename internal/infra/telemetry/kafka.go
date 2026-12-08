package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var kafkaDurationBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

// KafkaMetrics — метрики продюсера и консьюмера из docs/observability.md (п. 4).
type KafkaMetrics struct {
	publishDuration  metric.Float64Histogram
	eventsPublished  metric.Int64Counter
	commandsConsumed metric.Int64Counter
}

func NewKafkaMetrics(mp metric.MeterProvider) (*KafkaMetrics, error) {
	meter := mp.Meter(meterName)
	m := &KafkaMetrics{}
	var err error

	if m.publishDuration, err = meter.Float64Histogram("messaging.publish.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Длительность публикации сообщения в топик."),
		metric.WithExplicitBucketBoundaries(kafkaDurationBuckets...)); err != nil {
		return nil, fmt.Errorf("messaging.publish.duration: %w", err)
	}
	if m.eventsPublished, err = meter.Int64Counter("tripgo.events.published",
		metric.WithUnit("{event}"),
		metric.WithDescription("Опубликованные события (ok | error).")); err != nil {
		return nil, fmt.Errorf("tripgo.events.published: %w", err)
	}
	if m.commandsConsumed, err = meter.Int64Counter("tripgo.commands.consumed",
		metric.WithUnit("{command}"),
		metric.WithDescription("Обработанные команды (ok | duplicate | dlq).")); err != nil {
		return nil, fmt.Errorf("tripgo.commands.consumed: %w", err)
	}
	return m, nil
}

func (m *KafkaMetrics) PublishDuration(ctx context.Context, topic string, d time.Duration) {
	m.publishDuration.Record(ctx, d.Seconds(), metric.WithAttributes(
		attribute.String("messaging.destination.name", topic),
	))
}

func (m *KafkaMetrics) EventPublished(ctx context.Context, eventType, result string) {
	m.eventsPublished.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", eventType),
		attribute.String("result", result),
	))
}

func (m *KafkaMetrics) CommandConsumed(ctx context.Context, result string) {
	m.commandsConsumed.Add(ctx, 1, metric.WithAttributes(
		attribute.String("result", result),
	))
}

// RegisterConsumerLag регистрирует gauge tripgo.consumer.lag — сколько
// сообщений в топике ещё не прочитано consumer-группой.
func RegisterConsumerLag(mp metric.MeterProvider, lagFn func(context.Context) (int64, error), log *slog.Logger) error {
	_, err := mp.Meter(meterName).Int64ObservableGauge("tripgo.consumer.lag",
		metric.WithUnit("{message}"),
		metric.WithDescription("Лаг consumer-группы в топике команд."),
		metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
			lag, err := lagFn(ctx)
			if err != nil {
				log.WarnContext(ctx, "tripgo.consumer.lag not collected", slog.String("error", err.Error()))
				return nil
			}
			o.Observe(lag)
			return nil
		}))
	if err != nil {
		return fmt.Errorf("tripgo.consumer.lag: %w", err)
	}
	return nil
}
