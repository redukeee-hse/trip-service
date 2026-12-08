package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestProducer_PublishDLQ_SetsAllRequiredHeaders(t *testing.T) {
	t.Parallel()

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	fake := &fakeRecordProducer{}
	metrics := &fakePublishMetrics{}
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	p := newProducerWithClient(fake, "trip.events.v1", metrics, tp, propagation.TraceContext{}, func() time.Time { return now })

	orig := DLQRecord{
		Topic:     "trip.commands.v1",
		Partition: 2,
		Offset:    99,
		Key:       []byte("driver-1"),
		Value:     []byte(`{"broken":true}`),
		Headers:   []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
	}

	if err := p.PublishDLQ(context.Background(), "trip.commands.v1.dlq", orig, "invalid_payload", errors.New("missing user_id")); err != nil {
		t.Fatalf("PublishDLQ: %v", err)
	}
	if len(fake.got) != 1 {
		t.Fatalf("got %d records, want 1", len(fake.got))
	}
	rec := fake.got[0]
	if rec.Topic != "trip.commands.v1.dlq" {
		t.Errorf("topic = %q, want trip.commands.v1.dlq", rec.Topic)
	}
	if string(rec.Key) != "driver-1" || string(rec.Value) != `{"broken":true}` {
		t.Errorf("key/value changed: %q / %q", string(rec.Key), string(rec.Value))
	}

	headers := map[string]string{}
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	want := map[string]string{
		"content-type":           "application/json",
		"dlq.reason":             "invalid_payload",
		"dlq.error":              "missing user_id",
		"dlq.original_topic":     "trip.commands.v1",
		"dlq.original_partition": "2",
		"dlq.original_offset":    "99",
		"dlq.occurred_at":        now.Format(time.RFC3339Nano),
	}
	for k, v := range want {
		if headers[k] != v {
			t.Errorf("header %q = %q, want %q", k, headers[k], v)
		}
	}
	if headers["traceparent"] == "" {
		t.Error("expected traceparent header")
	}
}
