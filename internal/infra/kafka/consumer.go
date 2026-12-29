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

// recordCommitter — минимальный интерфейс для ручного коммита оффсетов
// (удобно подменять в unit-тестах без реального брокера).
type recordCommitter interface {
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
}

// Consumer читает топик команд в consumer-группе с ручным коммитом оффсетов
// и независимой параллельной обработкой партиций (внутри партиции — по порядку).
type Consumer struct {
	client     *kgo.Client
	committer  recordCommitter
	adm        *kadm.Client
	topic      string
	group      string
	handler    MessageHandler
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
	log        *slog.Logger

	cancel     context.CancelFunc
	workCtx    context.Context
	workCancel context.CancelFunc
	done       chan struct{}

	mu         sync.Mutex
	partitions map[string]*partitionWorker
}

func partitionKey(topic string, partition int32) string {
	return fmt.Sprintf("%s:%d", topic, partition)
}

type partitionWorker struct {
	ctx      context.Context
	cancel   context.CancelFunc
	ch       chan *kgo.Record
	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

func newPartitionWorker(parent context.Context) *partitionWorker {
	ctx, cancel := context.WithCancel(parent)
	return &partitionWorker{
		ctx:    ctx,
		cancel: cancel,
		ch:     make(chan *kgo.Record, 64),
		stopCh: make(chan struct{}),
		done:   make(chan struct{}),
	}
}

// stop сигнализирует воркеру прекратить брать новые сообщения из очереди
// (уже начатое сообщение доработает до конца или отмены w.ctx).
// Канал ch не закрывается, поэтому конкурентный enqueue никогда не словит
// send on closed channel.
func (w *partitionWorker) stop() {
	w.stopOnce.Do(func() {
		close(w.stopCh)
	})
}

// enqueue безопасно передаёт запись воркеру партиции, не паникуя при отзыве.
func (w *partitionWorker) enqueue(ctx context.Context, rec *kgo.Record) bool {
	select {
	case <-w.stopCh:
		return false
	case <-ctx.Done():
		return false
	default:
	}
	select {
	case w.ch <- rec:
		return true
	case <-w.stopCh:
		return false
	case <-ctx.Done():
		return false
	}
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
	workCtx, workCancel := context.WithCancel(context.Background())
	c := &Consumer{
		topic:      topic,
		group:      group,
		handler:    handler,
		tracer:     tp.Tracer("github.com/redukeee-hse/avitoService/internal/infra/kafka"),
		propagator: prop,
		log:        log,
		workCtx:    workCtx,
		workCancel: workCancel,
		partitions: make(map[string]*partitionWorker),
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(c.onAssigned),
		kgo.OnPartitionsRevoked(c.onRevoked),
		kgo.OnPartitionsLost(c.onRevoked),
	)
	if err != nil {
		workCancel()
		return nil, fmt.Errorf("kafka consumer client: %w", err)
	}
	c.client = client
	c.committer = client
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
// дорабатывает только уже начатые команды в пределах дедлайна ctx
// и закрывает клиент.
func (c *Consumer) Stop(ctx context.Context) error {
	if c.cancel == nil {
		c.workCancel()
		if c.client != nil {
			c.client.Close()
		}
		return nil
	}
	// По истечении дедлайна ctx отменяем контекст всех in-flight команд,
	// чтобы onRevoked/stopAllWorkers не подвесили client.Close().
	stopAfter := context.AfterFunc(ctx, c.workCancel)
	defer stopAfter()

	c.cancel()
	select {
	case <-c.done:
	case <-ctx.Done():
		c.workCancel()
		<-c.done
	}
	c.workCancel()
	if c.client != nil {
		c.client.Close()
	}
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
			c.client.AllowRebalance()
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
			c.dispatchRecords(ctx, p.Topic, p.Partition, p.Records)
		})
		c.client.AllowRebalance()
	}
}

func (c *Consumer) dispatchRecords(ctx context.Context, topic string, partition int32, records []*kgo.Record) {
	w := c.getWorker(partitionKey(topic, partition))
	if w == nil {
		return
	}
	for _, rec := range records {
		if !w.enqueue(ctx, rec) {
			return
		}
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
			w := newPartitionWorker(c.workCtx)
			c.partitions[tp] = w
			go c.consumePartition(w)
		}
	}
}

func (c *Consumer) onRevoked(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
	var workers []*partitionWorker
	c.mu.Lock()
	for topic, parts := range revoked {
		for _, p := range parts {
			tp := partitionKey(topic, p)
			if w, ok := c.partitions[tp]; ok {
				delete(c.partitions, tp)
				w.stop()
				workers = append(workers, w)
			}
		}
	}
	c.mu.Unlock()

	for _, w := range workers {
		select {
		case <-w.done:
		case <-ctx.Done():
			w.cancel()
			<-w.done
		}
		w.cancel()
	}
}

func (c *Consumer) stopAllWorkers() {
	c.mu.Lock()
	workers := make([]*partitionWorker, 0, len(c.partitions))
	for tp, w := range c.partitions {
		delete(c.partitions, tp)
		w.stop()
		workers = append(workers, w)
	}
	c.mu.Unlock()

	for _, w := range workers {
		<-w.done
		w.cancel()
	}
}

func (c *Consumer) getWorker(tp string) *partitionWorker {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.partitions[tp]
}

func (c *Consumer) consumePartition(w *partitionWorker) {
	defer close(w.done)
	for {
		select {
		case <-w.stopCh:
			return
		default:
		}
		select {
		case <-w.stopCh:
			return
		case rec := <-w.ch:
			if !c.processRecord(w.ctx, rec) {
				// Останавливаем обработку этой партиции на первом незавершённом оффсете,
				// чтобы успешный коммит N+1 не перескочил через проблемное сообщение N.
				w.stop()
				return
			}
		}
	}
}

func (c *Consumer) processRecord(parent context.Context, rec *kgo.Record) bool {
	ctx := ExtractTrace(parent, c.propagator, rec.Headers)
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
		return false
	}

	if err := c.committer.CommitRecords(ctx, rec); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "commit offset")
		c.log.ErrorContext(ctx, "commit kafka offset failed",
			slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)),
			slog.Int64("offset", rec.Offset),
			slog.Any("error", err))
		return false
	}
	return true
}
