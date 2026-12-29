package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
)

const (
	EventTypeTripCompleted = "trip.completed"
	contentTypeJSON        = "application/json"
	defaultPublishTimeout  = 5 * time.Second
)

type publishMetrics interface {
	PublishDuration(ctx context.Context, topic string, d time.Duration)
	EventPublished(ctx context.Context, eventType, result string)
}

// recordProducer — минимальный интерфейс поверх *kgo.Client, чтобы
// unit-тесты могли подменять отправку без реального брокера.
type recordProducer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
	Close()
}

// Producer публикует события поездок (и позже DLQ-сообщения) в Kafka.
type Producer struct {
	client         recordProducer
	eventsTopic    string
	metrics        publishMetrics
	tracer         trace.Tracer
	propagator     propagation.TextMapPropagator
	now            func() time.Time
	publishTimeout time.Duration
}

// NewProducer создаёт продюсер с подключением к брокерам.
func NewProducer(
	brokers []string,
	eventsTopic string,
	metrics publishMetrics,
	tp trace.TracerProvider,
	prop propagation.TextMapPropagator,
) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka producer client: %w", err)
	}
	return newProducerWithClient(client, eventsTopic, metrics, tp, prop, time.Now), nil
}

func newProducerWithClient(
	client recordProducer,
	eventsTopic string,
	metrics publishMetrics,
	tp trace.TracerProvider,
	prop propagation.TextMapPropagator,
	now func() time.Time,
) *Producer {
	return &Producer{
		client:         client,
		eventsTopic:    eventsTopic,
		metrics:        metrics,
		tracer:         tp.Tracer("github.com/redukeee-hse/avitoService/internal/infra/kafka"),
		propagator:     prop,
		now:            now,
		publishTimeout: defaultPublishTimeout,
	}
}

// Close закрывает соединение продюсера.
func (p *Producer) Close() {
	p.client.Close()
}

// ProduceRaw отправляет готовую запись в Kafka со спаном publish,
// пробросом traceparent и записью метрики messaging.publish.duration.
func (p *Producer) ProduceRaw(ctx context.Context, rec *kgo.Record) error {
	ctx, span := p.tracer.Start(ctx, "kafka.publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.destination.name", rec.Topic)))
	defer span.End()

	InjectTrace(ctx, p.propagator, &rec.Headers)

	pubCtx, cancel := context.WithTimeout(ctx, p.publishTimeout)
	defer cancel()

	start := time.Now()
	err := p.client.ProduceSync(pubCtx, rec).FirstErr()
	p.metrics.PublishDuration(pubCtx, rec.Topic, time.Since(start))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "kafka publish")
		return fmt.Errorf("produce to %s: %w", rec.Topic, err)
	}
	return nil
}

// TripCompleted публикует JSON-событие TripCompletedEvent в p.eventsTopic.
func (p *Producer) TripCompleted(ctx context.Context, t trip.Trip) error {
	var finishedAt time.Time
	if t.FinishedAt != nil {
		finishedAt = t.FinishedAt.UTC()
	}
	eventID := uuid.NewString()
	event := struct {
		EventID    string    `json:"event_id"`
		EventType  string    `json:"event_type"`
		TripID     string    `json:"trip_id"`
		UserID     string    `json:"user_id"`
		DriverID   string    `json:"driver_id"`
		Price      int64     `json:"price"`
		StartedAt  time.Time `json:"started_at"`
		FinishedAt time.Time `json:"finished_at"`
		OccurredAt time.Time `json:"occurred_at"`
	}{
		EventID:    eventID,
		EventType:  EventTypeTripCompleted,
		TripID:     t.ID.String(),
		UserID:     t.UserID.String(),
		DriverID:   t.DriverID.String(),
		Price:      t.Price,
		StartedAt:  t.StartedAt.UTC(),
		FinishedAt: finishedAt,
		OccurredAt: p.now().UTC(),
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal trip completed event: %w", err)
	}
	rec := &kgo.Record{
		Topic: p.eventsTopic,
		Key:   []byte(t.ID.String()),
		Value: payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(EventTypeTripCompleted)},
			{Key: "event_id", Value: []byte(eventID)},
			{Key: "content-type", Value: []byte(contentTypeJSON)},
		},
	}
	if err := p.ProduceRaw(ctx, rec); err != nil {
		p.metrics.EventPublished(ctx, EventTypeTripCompleted, "error")
		return fmt.Errorf("produce trip completed event: %w", err)
	}
	p.metrics.EventPublished(ctx, EventTypeTripCompleted, "ok")
	return nil
}
