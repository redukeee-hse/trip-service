package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
)

type fakeRecordProducer struct {
	got       []*kgo.Record
	err       error
	blockWait bool
}

func (f *fakeRecordProducer) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.got = append(f.got, rs...)
	err := f.err
	if f.blockWait {
		<-ctx.Done()
		err = ctx.Err()
	}
	res := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		res = append(res, kgo.ProduceResult{Record: r, Err: err})
	}
	return res
}

func (f *fakeRecordProducer) Close() {}

type fakePublishMetrics struct {
	durations []string
	events    []string
}

func (m *fakePublishMetrics) PublishDuration(_ context.Context, topic string, _ time.Duration) {
	m.durations = append(m.durations, topic)
}

func (m *fakePublishMetrics) EventPublished(_ context.Context, eventType, result string) {
	m.events = append(m.events, eventType+":"+result)
}

func TestProducer_TripCompleted_Success(t *testing.T) {
	t.Parallel()

	spanExp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	fake := &fakeRecordProducer{}
	metrics := &fakePublishMetrics{}
	now := time.Date(2026, 11, 10, 12, 18, 0, 0, time.UTC)
	started := now.Add(-18 * time.Minute)
	finished := now

	p := newProducerWithClient(fake, "trip.events.v1", metrics, tp, propagation.TraceContext{}, func() time.Time { return now })

	tr := trip.Trip{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Price:      1450,
		Status:     trip.StatusCompleted,
		StartedAt:  started,
		FinishedAt: &finished,
	}

	if err := p.TripCompleted(context.Background(), tr); err != nil {
		t.Fatalf("TripCompleted: %v", err)
	}
	if len(fake.got) != 1 {
		t.Fatalf("produced = %d, want 1", len(fake.got))
	}
	rec := fake.got[0]
	if rec.Topic != "trip.events.v1" {
		t.Errorf("topic = %q, want trip.events.v1", rec.Topic)
	}
	if string(rec.Key) != tr.ID.String() {
		t.Errorf("key = %q, want %q", string(rec.Key), tr.ID)
	}

	var body map[string]any
	if err := json.Unmarshal(rec.Value, &body); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if body["event_type"] != EventTypeTripCompleted || body["trip_id"] != tr.ID.String() {
		t.Errorf("unexpected payload: %+v", body)
	}

	headers := map[string]string{}
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	if headers["event_type"] != EventTypeTripCompleted {
		t.Errorf("header event_type = %q", headers["event_type"])
	}
	if headers["event_id"] == "" || headers["event_id"] != body["event_id"] {
		t.Errorf("header event_id = %q, body event_id = %v", headers["event_id"], body["event_id"])
	}
	if headers["content-type"] != contentTypeJSON {
		t.Errorf("header content-type = %q", headers["content-type"])
	}
	if headers["traceparent"] == "" {
		t.Error("expected traceparent header to be injected")
	}
	if len(metrics.events) != 1 || metrics.events[0] != "trip.completed:ok" {
		t.Errorf("metrics.events = %v, want [trip.completed:ok]", metrics.events)
	}
	if len(metrics.durations) != 1 || metrics.durations[0] != "trip.events.v1" {
		t.Errorf("metrics.durations = %v", metrics.durations)
	}
}

func TestProducer_TripCompleted_Error(t *testing.T) {
	t.Parallel()

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	fake := &fakeRecordProducer{err: errors.New("broker unavailable")}
	metrics := &fakePublishMetrics{}
	p := newProducerWithClient(fake, "trip.events.v1", metrics, tp, propagation.TraceContext{}, time.Now)

	err := p.TripCompleted(context.Background(), trip.Trip{ID: uuid.New()})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if len(metrics.events) != 1 || metrics.events[0] != "trip.completed:error" {
		t.Errorf("metrics.events = %v, want [trip.completed:error]", metrics.events)
	}
}

func TestProducer_ProduceRaw_AppliesTimeoutWithoutDeadline(t *testing.T) {
	t.Parallel()

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	fake := &fakeRecordProducer{blockWait: true}
	metrics := &fakePublishMetrics{}
	p := newProducerWithClient(fake, "trip.events.v1", metrics, tp, propagation.TraceContext{}, time.Now)
	p.publishTimeout = 50 * time.Millisecond

	start := time.Now()
	err := p.TripCompleted(context.Background(), trip.Trip{ID: uuid.New()})
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > time.Second {
		t.Fatalf("publish waited too long: %v", elapsed)
	}
	if len(metrics.events) != 1 || metrics.events[0] != "trip.completed:error" {
		t.Errorf("metrics.events = %v, want [trip.completed:error]", metrics.events)
	}
}
