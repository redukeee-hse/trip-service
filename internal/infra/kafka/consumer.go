package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Message — входящее сообщение Kafka, передаваемое в обработчик.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []kgo.RecordHeader
}

// MessageHandler обрабатывает одно сообщение. Возврат nil означает,
// что оффсет можно коммитить (успех, дубль или успешная отправка в DLQ).
type MessageHandler interface {
	Handle(ctx context.Context, msg Message) error
}

// Consumer читает топик команд в consumer-группе с ручным коммитом оффсетов
// и независимой параллельной обработкой партиций (внутри партиции — по порядку).
type Consumer struct {
	client     *kgo.Client
	adm        *kadm.Client
	topic      string
	group      string
	handler    MessageHandler
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
	log        *slog.Logger

	cancel context.CancelFunc
	done   chan struct{}

	mu         sync.Mutex
	partitions map[string]*partitionWorker
}

func partitionKey(topic string, partition int32) string {
	return fmt.Sprintf("%s:%d", topic, partition)
}

type partitionWorker struct {
	ch   chan *kgo.Record
	done chan struct{}
}

// NewConsumer создаёт consumer с выключенным автокоммитом (at-least-once).
func NewConsumer(
	brokers []string,
	topic string,
	group string,
	handler MessageHandler,
	tp trace.TracerProvider,
	prop propagation.TextMapPropagator,
	log *slog.Logger,
) (*Consumer, error) {
	c := &Consumer{
		topic:      topic,
		group:      group,
		handler:    handler,
		tracer:     tp.Tracer("github.com/redukeee-hse/avitoService/internal/infra/kafka"),
		propagator: prop,
		log:        log,
		partitions: make(map[string]*partitionWorker),
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(c.onAssigned),
		kgo.OnPartitionsRevoked(c.onRevoked),
		kgo.OnPartitionsLost(c.onRevoked),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer client: %w", err)
	}
	c.client = client
	c.adm = kadm.NewClient(client)
	return c, nil
}

// Start запускает фоновый цикл чтения из Kafka.
func (c *Consumer) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	c.done = make(chan struct{})
	go func() {
		defer close(c.done)
		c.run(ctx)
	}()
}

// Stop мягко останавливает консьюмер: прекращает чтение новых пачек,
// дожидается завершения текущих сообщений по партициям и закрывает клиент.
func (c *Consumer) Stop(ctx context.Context) error {
	if c.cancel == nil {
		return nil
	}
	c.cancel()
	select {
	case <-c.done:
	case <-ctx.Done():
	}
	c.client.Close()
	return ctx.Err()
}

// Lag возвращает суммарный лаг consumer-группы по топику команд для gauge tripgo.consumer.lag.
func (c *Consumer) Lag(ctx context.Context) (int64, error) {
	lags, err := c.adm.Lag(ctx, c.group)
	if err != nil {
		return 0, fmt.Errorf("describe group lag: %w", err)
	}
	gl, ok := lags[c.group]
	if !ok {
		return 0, nil
	}
	if gl.FetchErr != nil {
		return 0, gl.FetchErr
	}
	return gl.Lag.Total(), nil
}

func (c *Consumer) run(ctx context.Context) {
	c.log.InfoContext(ctx, "kafka consumer started",
		slog.String("topic", c.topic),
		slog.String("group", c.group))
	defer func() {
		c.stopAllWorkers()
		c.log.InfoContext(context.WithoutCancel(ctx), "kafka consumer stopped",
			slog.String("topic", c.topic),
			slog.String("group", c.group))
	}()

	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			c.log.WarnContext(ctx, "kafka fetch error",
				slog.String("topic", topic),
				slog.Int("partition", int(partition)),
				slog.Any("error", err))
		})
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			w := c.getWorker(partitionKey(p.Topic, p.Partition))
			if w == nil {
				return
			}
			for _, rec := range p.Records {
				select {
				case w.ch <- rec:
				case <-ctx.Done():
					return
				}
			}
		})
	}
}

func (c *Consumer) onAssigned(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, parts := range assigned {
		for _, p := range parts {
			tp := partitionKey(topic, p)
			if _, exists := c.partitions[tp]; exists {
				continue
			}
			w := &partitionWorker{
				ch:   make(chan *kgo.Record, 64),
				done: make(chan struct{}),
			}
			c.partitions[tp] = w
			go c.consumePartition(w)
		}
	}
}

func (c *Consumer) onRevoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	var workers []*partitionWorker
	c.mu.Lock()
	for topic, parts := range revoked {
		for _, p := range parts {
			tp := partitionKey(topic, p)
			if w, ok := c.partitions[tp]; ok {
				delete(c.partitions, tp)
				close(w.ch)
				workers = append(workers, w)
			}
		}
	}
	c.mu.Unlock()

	for _, w := range workers {
		<-w.done
	}
}

func (c *Consumer) stopAllWorkers() {
	c.mu.Lock()
	workers := make([]*partitionWorker, 0, len(c.partitions))
	for tp, w := range c.partitions {
		delete(c.partitions, tp)
		close(w.ch)
		workers = append(workers, w)
	}
	c.mu.Unlock()

	for _, w := range workers {
		<-w.done
	}
}

func (c *Consumer) getWorker(tp string) *partitionWorker {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.partitions[tp]
}

func (c *Consumer) consumePartition(w *partitionWorker) {
	defer close(w.done)
	for rec := range w.ch {
		c.processRecord(rec)
	}
}

func (c *Consumer) processRecord(rec *kgo.Record) {
	ctx := ExtractTrace(context.Background(), c.propagator, rec.Headers)
	ctx, span := c.tracer.Start(ctx, "kafka.consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.Int64("messaging.kafka.message.offset", rec.Offset),
			attribute.Int("messaging.kafka.destination.partition", int(rec.Partition)),
		))
	defer span.End()

	msg := Message{
		Topic:     rec.Topic,
		Partition: rec.Partition,
		Offset:    rec.Offset,
		Key:       rec.Key,
		Value:     rec.Value,
		Headers:   rec.Headers,
	}
	if err := c.handler.Handle(ctx, msg); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "consume command")
		c.log.ErrorContext(ctx, "handle kafka message failed, offset not committed",
			slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)),
			slog.Int64("offset", rec.Offset),
			slog.Any("error", err))
		return
	}

	if err := c.client.CommitRecords(ctx, rec); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "commit offset")
		c.log.ErrorContext(ctx, "commit kafka offset failed",
			slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)),
			slog.Int64("offset", rec.Offset),
			slog.Any("error", err))
	}
}
