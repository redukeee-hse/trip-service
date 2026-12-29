package kafka

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// TestTracePropagationAcrossKafka проверяет сквозную трассировку через заголовки
// Kafka (W3C TraceContext): consumer продолжает тот же TraceID, что и producer,
// а родительский спан consumer'а — спан producer'а.
func TestTracePropagationAcrossKafka(t *testing.T) {
	t.Parallel()

	spanExp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	prop := propagation.TraceContext{}
	tracer := tp.Tracer("test")

	pubCtx, pubSpan := tracer.Start(context.Background(), "kafka.publish")
	var headers []kgo.RecordHeader
	InjectTrace(pubCtx, prop, &headers)
	pubSC := pubSpan.SpanContext()
	pubSpan.End()

	extracted := ExtractTrace(context.Background(), prop, headers)
	_, consumeSpan := tracer.Start(extracted, "kafka.consume")
	consumeSC := consumeSpan.SpanContext()
	consumeSpan.End()

	if consumeSC.TraceID() != pubSC.TraceID() {
		t.Fatalf("consume TraceID = %s, want %s", consumeSC.TraceID(), pubSC.TraceID())
	}

	spans := spanExp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	var consumeRecorded tracetest.SpanStub
	for _, s := range spans {
		if s.Name == "kafka.consume" {
			consumeRecorded = s
		}
	}
	if consumeRecorded.Parent.SpanID() != pubSC.SpanID() {
		t.Errorf("consume parent SpanID = %s, want publish SpanID %s", consumeRecorded.Parent.SpanID(), pubSC.SpanID())
	}
	if !trace.SpanContextFromContext(extracted).IsValid() {
		t.Error("expected valid extracted SpanContext")
	}
}
