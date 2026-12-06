package positions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/redukeee-hse/avitoService/internal/gateway/push"
)

// Pool — фиксированное число воркеров на всё время работы сервиса.
type Pool struct {
	queue   *Queue
	repo    staleChecker
	push    pusher
	cfg     PoolConfig
	metrics poolMetrics
	tracer  trace.Tracer
	log     *slog.Logger
	now     func() time.Time
}

type PoolConfig struct {
	Workers        int
	RequestTimeout time.Duration
	StaleAfter     time.Duration
}

func NewPool(
	queue *Queue,
	repo staleChecker,
	push pusher,
	cfg PoolConfig,
	metrics poolMetrics,
	tracer trace.Tracer,
	log *slog.Logger,
	now func() time.Time,
) *Pool {
	return &Pool{
		queue:   queue,
		repo:    repo,
		push:    push,
		cfg:     cfg,
		metrics: metrics,
		tracer:  tracer,
		log:     log,
		now:     now,
	}
}

// Run блокируется, пока не выйдут все воркеры: очередь закрыта и пуста
// (мягкая остановка) или отменён ctx (жёсткая).
func (p *Pool) Run(ctx context.Context) {
	p.log.InfoContext(ctx, "position workers started", slog.Int("workers", p.cfg.Workers))
	defer p.log.InfoContext(context.WithoutCancel(ctx), "position workers stopped")

	var wg sync.WaitGroup
	for range p.cfg.Workers {
		wg.Go(func() {
			p.worker(ctx)
		})
	}

	wg.Wait()
}

func (p *Pool) worker(ctx context.Context) {
	for {
		t, ok := p.queue.Take(ctx)
		if !ok {
			return
		}
		p.handle(ctx, t)
	}
}

func (p *Pool) handle(ctx context.Context, t Task) {
	id := t.Trip.ID

	// Link, а не родитель: обход сканера заканчивается раньше обработки.
	ctx, span := p.tracer.Start(ctx, "positions.request",
		trace.WithNewRoot(),
		trace.WithLinks(trace.Link{SpanContext: t.Origin}),
		trace.WithAttributes(attribute.String("trip.id", id.String())))
	defer span.End()

	// После вызова, а не до: пока идёт вызов, сканер не поставит поездку снова.
	var sentAt time.Time
	defer func() { p.queue.done(id, sentAt) }()

	p.metrics.WorkerBusy(ctx)
	defer p.metrics.WorkerIdle(ctx)

	start := p.now()
	defer func() {
		if recovered := recover(); recovered != nil {
			err := fmt.Errorf("request position panicked: %v", recovered)
			p.metrics.Request(ctx, string(ResultError), p.now().Sub(start))
			span.RecordError(err)
			span.SetStatus(codes.Error, "request position")
			span.SetAttributes(attribute.String("result", string(ResultError)))
			p.log.ErrorContext(ctx, "request position panicked",
				slog.String("trip_id", id.String()),
				slog.String("driver_id", t.Trip.DriverID.String()),
				slog.Any("error", err),
				slog.String("stack", string(debug.Stack())))
		}
	}()
	stale, err := p.repo.StillStale(ctx, t.Trip, start.Add(-p.cfg.StaleAfter))
	if err != nil {
		p.recordError(ctx, span, t, err, p.now().Sub(start))
		return
	}
	if !stale {
		p.metrics.Request(ctx, string(ResultCancelled), 0)
		span.SetAttributes(attribute.String("result", string(ResultCancelled)))
		return
	}
	if ctx.Err() != nil {
		return
	}

	callCtx, cancel := context.WithTimeout(ctx, p.cfg.RequestTimeout)
	defer cancel()
	start = p.now()
	sentAt = start
	err = p.push.RequestPosition(callCtx, id, t.Trip.DriverID)
	elapsed := p.now().Sub(start)

	if err != nil {
		p.recordError(ctx, span, t, err, elapsed)
		return
	}
	p.metrics.Request(ctx, string(ResultSuccess), elapsed)
	span.SetAttributes(attribute.String("result", string(ResultSuccess)))
}

func (p *Pool) recordError(ctx context.Context, span trace.Span, t Task, err error, elapsed time.Duration) {
	p.metrics.Request(ctx, string(ResultError), elapsed)
	span.RecordError(err)
	span.SetStatus(codes.Error, "request position")
	span.SetAttributes(attribute.String("result", string(ResultError)))
	level := slog.LevelError
	if errors.Is(err, push.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
		level = slog.LevelWarn
	}
	p.log.Log(ctx, level, "request position failed",
		slog.String("trip_id", t.Trip.ID.String()),
		slog.String("driver_id", t.Trip.DriverID.String()),
		slog.Any("error", err))
}
