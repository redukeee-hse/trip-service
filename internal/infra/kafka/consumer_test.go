package kafka

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const testCommandsTopic = "trip.commands.v1"

type fakeCommitter struct {
	mu        sync.Mutex
	committed []int64
	err       error
}

func (f *fakeCommitter) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	if f.err != nil {
		return f.err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range rs {
		f.committed = append(f.committed, r.Offset)
	}
	return nil
}

func (f *fakeCommitter) offsets() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int64, len(f.committed))
	copy(out, f.committed)
	return out
}

type handlerFunc func(ctx context.Context, msg Message) error

func (f handlerFunc) Handle(ctx context.Context, msg Message) error { return f(ctx, msg) }

func newTestConsumer(t *testing.T, h MessageHandler, committer recordCommitter) *Consumer {
	t.Helper()
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	workCtx, workCancel := context.WithCancel(context.Background())
	t.Cleanup(workCancel)

	return &Consumer{
		committer:  committer,
		topic:      testCommandsTopic,
		group:      "trip-service",
		handler:    h,
		tracer:     tp.Tracer("test"),
		propagator: propagation.TraceContext{},
		log:        slog.New(slog.DiscardHandler),
		workCtx:    workCtx,
		workCancel: workCancel,
		partitions: make(map[string]*partitionWorker),
	}
}

// Проверяем, что при ошибке обработки записи N (например, упала запись в DLQ)
// воркер партиции останавливается и НЕ переходит к N+1 — иначе коммит N+1
// перескочил бы через N и потерял сообщение.
func TestConsumer_ErrorOnRecordNHaltsPartitionBeforeNPlusOne(t *testing.T) {
	t.Parallel()

	committer := &fakeCommitter{}
	var mu sync.Mutex
	var handled []int64

	h := handlerFunc(func(_ context.Context, msg Message) error {
		mu.Lock()
		handled = append(handled, msg.Offset)
		mu.Unlock()
		if msg.Offset == 10 {
			return errors.New("dlq unavailable")
		}
		return nil
	})

	c := newTestConsumer(t, h, committer)
	c.onAssigned(context.Background(), nil, map[string][]int32{testCommandsTopic: {0}})

	w := c.getWorker(partitionKey(testCommandsTopic, 0))
	records := []*kgo.Record{
		{Topic: testCommandsTopic, Partition: 0, Offset: 10},
		{Topic: testCommandsTopic, Partition: 0, Offset: 11},
	}
	c.dispatchRecords(context.Background(), testCommandsTopic, 0, records)

	select {
	case <-w.done:
	case <-time.After(time.Second):
		t.Fatal("partition worker did not halt after error on offset 10")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(handled) != 1 || handled[0] != 10 {
		t.Fatalf("handled offsets = %v, want [10] (offset 11 must not be processed)", handled)
	}
	if got := committer.offsets(); len(got) != 0 {
		t.Fatalf("committed offsets = %v, want empty (offset 10 failed)", got)
	}
}

// Проверяем, что rebalance (onRevoked) на непустой очереди и при конкурентной
// отправке пачки не паникует (нет send on closed channel) и не дренирует
// необработанный хвост буфера.
func TestConsumer_RebalanceWithNonEmptyQueueSafeAndDropsQueued(t *testing.T) {
	t.Parallel()

	committer := &fakeCommitter{}
	startedFirst := make(chan struct{})
	releaseFirst := make(chan struct{})

	var mu sync.Mutex
	var handled []int64

	h := handlerFunc(func(_ context.Context, msg Message) error {
		mu.Lock()
		handled = append(handled, msg.Offset)
		mu.Unlock()
		if msg.Offset == 0 {
			close(startedFirst)
			<-releaseFirst
		}
		return nil
	})

	c := newTestConsumer(t, h, committer)
	c.onAssigned(context.Background(), nil, map[string][]int32{testCommandsTopic: {0}})

	// Кладём 10 записей в буфер партиции: запись 0 начинает обрабатываться,
	// записи 1..9 лежат в очереди.
	recs := make([]*kgo.Record, 10)
	for i := range recs {
		recs[i] = &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: int64(i)}
	}
	c.dispatchRecords(context.Background(), testCommandsTopic, 0, recs)

	<-startedFirst

	// Запускаем onRevoked параллельно с ещё одной попыткой dispatchRecords
	// — паники send on closed channel быть не должно.
	revokedDone := make(chan struct{})
	go func() {
		defer close(revokedDone)
		c.onRevoked(context.Background(), nil, map[string][]int32{testCommandsTopic: {0}})
	}()

	// Даём onRevoked время остановить воркер, пока запись 0 ещё выполняется.
	time.Sleep(20 * time.Millisecond)
	c.dispatchRecords(context.Background(), testCommandsTopic, 0, []*kgo.Record{
		{Topic: testCommandsTopic, Partition: 0, Offset: 99},
	})

	close(releaseFirst)

	select {
	case <-revokedDone:
	case <-time.After(time.Second):
		t.Fatal("onRevoked timed out")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(handled) != 1 || handled[0] != 0 {
		t.Fatalf("handled = %v, want only already-started [0]", handled)
	}
	if got := committer.offsets(); len(got) != 1 || got[0] != 0 {
		t.Fatalf("committed = %v, want [0]", got)
	}
}

// Проверяем, что при истечении дедлайна Stop(ctx) / onRevoked(ctx) контекст
// зависшего обработчика отменяется и остановка не висит бесконечно.
func TestConsumer_OnRevokedCancelsInFlightHandlerOnDeadline(t *testing.T) {
	t.Parallel()

	committer := &fakeCommitter{}
	started := make(chan struct{})
	ctxCanceled := make(chan struct{})

	h := handlerFunc(func(ctx context.Context, _ Message) error {
		close(started)
		<-ctx.Done()
		close(ctxCanceled)
		return ctx.Err()
	})

	c := newTestConsumer(t, h, committer)
	c.onAssigned(context.Background(), nil, map[string][]int32{testCommandsTopic: {0}})
	c.dispatchRecords(context.Background(), testCommandsTopic, 0, []*kgo.Record{
		{Topic: testCommandsTopic, Partition: 0, Offset: 1},
	})
	<-started

	revCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	c.onRevoked(revCtx, nil, map[string][]int32{testCommandsTopic: {0}})
	if time.Since(start) > time.Second {
		t.Fatalf("onRevoked waited too long: %v", time.Since(start))
	}

	select {
	case <-ctxCanceled:
	case <-time.After(time.Second):
		t.Fatal("expected in-flight handler ctx to be canceled")
	}
}
