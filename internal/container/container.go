// Package container — единственное место, где создаются конкретные реализации
// и связываются между собой. Здесь и только здесь встречаются pgxpool и
// конструкторы репозиториев; остальной код получает зависимости аргументами
// и знает только свои интерфейсы из contract.go.
package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/redukeee-hse/avitoService/internal/config"
	"github.com/redukeee-hse/avitoService/internal/consumer/tripcommands"
	"github.com/redukeee-hse/avitoService/internal/gateway/push"
	grpcserver "github.com/redukeee-hse/avitoService/internal/grpc/server"
	addpositiongrpc "github.com/redukeee-hse/avitoService/internal/grpc/trip/addposition"
	creategrpc "github.com/redukeee-hse/avitoService/internal/grpc/trip/create"
	finishgrpc "github.com/redukeee-hse/avitoService/internal/grpc/trip/finish"
	getgrpc "github.com/redukeee-hse/avitoService/internal/grpc/trip/get"
	listpositionsgrpc "github.com/redukeee-hse/avitoService/internal/grpc/trip/listpositions"
	watchpositionsgrpc "github.com/redukeee-hse/avitoService/internal/grpc/trip/watchpositions"
	"github.com/redukeee-hse/avitoService/internal/http/health"
	"github.com/redukeee-hse/avitoService/internal/http/middleware"
	"github.com/redukeee-hse/avitoService/internal/http/router"
	addpositionhttp "github.com/redukeee-hse/avitoService/internal/http/trip/addposition"
	createhttp "github.com/redukeee-hse/avitoService/internal/http/trip/create"
	finishhttp "github.com/redukeee-hse/avitoService/internal/http/trip/finish"
	gethttp "github.com/redukeee-hse/avitoService/internal/http/trip/get"
	listpositionshttp "github.com/redukeee-hse/avitoService/internal/http/trip/listpositions"
	"github.com/redukeee-hse/avitoService/internal/infra/kafka"
	"github.com/redukeee-hse/avitoService/internal/infra/positionstream"
	"github.com/redukeee-hse/avitoService/internal/infra/postgres"
	"github.com/redukeee-hse/avitoService/internal/infra/postgres/transaction"
	"github.com/redukeee-hse/avitoService/internal/infra/telemetry"
	triprepo "github.com/redukeee-hse/avitoService/internal/repository/trip"
	addpositionuc "github.com/redukeee-hse/avitoService/internal/usecase/trip/addposition"
	createuc "github.com/redukeee-hse/avitoService/internal/usecase/trip/create"
	finishuc "github.com/redukeee-hse/avitoService/internal/usecase/trip/finish"
	getuc "github.com/redukeee-hse/avitoService/internal/usecase/trip/get"
	listpositionsuc "github.com/redukeee-hse/avitoService/internal/usecase/trip/listpositions"
	"github.com/redukeee-hse/avitoService/internal/worker/positions"
)

// Container — то, что нужно main: что запустить, чем логировать и что
// закрыть при остановке.
type Container struct {
	Server     *http.Server
	GRPCServer *grpc.Server
	Logger     *slog.Logger
	Positions  *positions.Service
	Consumer   *kafka.Consumer
	pool       *pgxpool.Pool
	push       *push.Client
	producer   *kafka.Producer
	posHub     *positionstream.Hub
	telemetry  *telemetry.Providers
}

// New собирает приложение снизу вверх: infra → repository → usecase → http.
func New(ctx context.Context, cfg config.Config) (c *Container, err error) {
	// infra: телеметрия первой — её провайдеры нужны пулу и middleware.
	logger := telemetry.NewLogger(os.Stdout, cfg.LogLvl, cfg.Telemetry.ServiceName)

	providers, err := telemetry.Setup(ctx, cfg.Telemetry, logger)
	if err != nil {
		return nil, fmt.Errorf("telemetry: %w", err)
	}
	// Если сборка дальше упадёт, экспорт телеметрии надо остановить.
	defer func() {
		if err != nil {
			err = errors.Join(err, providers.Shutdown(context.WithoutCancel(ctx)))
		}
	}()

	pool, err := postgres.New(ctx, cfg.DB, providers.Tracer, providers.Meter)
	if err != nil {
		return nil, fmt.Errorf("postgres pool: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, cfg.DB.ConnectTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping: %w", err)
	}
	txManager := transaction.New(pool)

	tripMetrics, err := telemetry.NewTripMetrics(providers.Meter)
	if err != nil {
		pool.Close()
		return nil, err
	}

	// repository: репозиторий берёт соединение у того же менеджера, что
	// открывает транзакции, поэтому запросы внутри tx.Do идут в транзакции.
	trips := triprepo.New(txManager, cfg.DB.QueryTimeout)
	if err := telemetry.RegisterActiveTrips(providers.Meter, trips, logger); err != nil {
		pool.Close()
		return nil, err
	}

	positionMetrics, err := telemetry.NewPositionMetrics(providers.Meter)
	if err != nil {
		pool.Close()
		return nil, err
	}

	kafkaMetrics, err := telemetry.NewKafkaMetrics(providers.Meter)
	if err != nil {
		pool.Close()
		return nil, err
	}
	kafkaProducer, err := kafka.NewProducer(
		cfg.Kafka.Brokers,
		cfg.Kafka.EventsTopic,
		kafkaMetrics,
		providers.Tracer,
		providers.Propagator,
	)
	if err != nil {
		pool.Close()
		return nil, err
	}

	// worker: очередь нужна ручке координат, поэтому создаётся раньше usecase.
	queue := positions.NewQueue(cfg.Positions.QueueSize, cfg.Positions.CheckInterval, time.Now)
	queue.OnCancel(func() {
		positionMetrics.Request(context.Background(), string(positions.ResultCancelled), 0)
	})
	if err := telemetry.RegisterQueueSize(providers.Meter, queue.Len); err != nil {
		pool.Close()
		return nil, err
	}
	pushClient, err := push.New(
		cfg.Push.URL,
		cfg.Push.RequestTimeout,
		providers.Tracer,
		providers.Meter,
		providers.Propagator,
	)
	if err != nil {
		pool.Close()
		return nil, err
	}
	tracer := providers.Tracer.Tracer("github.com/redukeee-hse/avitoService/internal/worker/positions")
	positionsSvc := positions.NewService(
		positions.NewScanner(trips, queue, positions.ScannerConfig{
			Interval:   cfg.Positions.CheckInterval,
			StaleAfter: cfg.Positions.StaleAfter,
			BatchSize:  uint64(cfg.Positions.ScanBatchSize), //nolint:gosec // > 0, проверено в config
		}, positions.NewTimeTicker, time.Now, tracer, positionMetrics, logger),
		queue,
		positions.NewPool(queue, trips, pushClient, positions.PoolConfig{
			Workers:        cfg.Positions.Workers,
			RequestTimeout: cfg.Push.RequestTimeout,
			StaleAfter:     cfg.Positions.StaleAfter,
		}, positionMetrics, tracer, logger, time.Now),
	)

	// usecase: один *triprepo.Repository реализует все узкие интерфейсы,
	// компилятор проверяет это прямо здесь.
	posHub := positionstream.NewHub(positionstream.DefaultBufferSize)
	now := time.Now
	createTrip := createuc.New(txManager, trips, trips, now, tripMetrics, logger)
	getTrip := getuc.New(trips)
	finishTrip := finishuc.New(txManager, trips, now, tripMetrics, kafkaProducer, logger).WithStream(posHub)
	addPosition := addpositionuc.New(txManager, trips, queue, positionMetrics, now).WithStream(posHub)
	listPositions := listpositionsuc.New(trips)

	// consumer: обрабатывает CreateTripCommand из trip.commands.v1 идемпотентно.
	commandsHandler := tripcommands.New(
		txManager, trips, createTrip, kafkaProducer, cfg.Kafka.DLQTopic, kafkaMetrics, logger,
	)
	kafkaConsumer, err := kafka.NewConsumer(
		cfg.Kafka.Brokers,
		cfg.Kafka.CommandsTopic,
		cfg.Kafka.ConsumerGroup,
		commandsHandler,
		providers.Tracer,
		providers.Propagator,
		logger,
	)
	if err != nil {
		kafkaProducer.Close()
		_ = pushClient.Close()
		pool.Close()
		return nil, err
	}
	if err := telemetry.RegisterConsumerLag(providers.Meter, kafkaConsumer.Lag, logger); err != nil {
		_ = kafkaConsumer.Stop(context.WithoutCancel(ctx))
		kafkaProducer.Close()
		_ = pushClient.Close()
		pool.Close()
		return nil, err
	}

	// http
	routes := router.New(router.Handlers{
		Create:        createhttp.New(createTrip),
		Get:           gethttp.New(getTrip),
		Finish:        finishhttp.New(finishTrip),
		AddPosition:   addpositionhttp.New(addPosition),
		ListPositions: listpositionshttp.New(listPositions),
		Health:        health.New(pool, cfg.PingTimeout),
	})

	metrics, err := middleware.Metrics(providers.Meter, routes)
	if err != nil {
		_ = pushClient.Close()
		pool.Close()
		return nil, err
	}

	// grpc: те же самые usecase без дублирования бизнес-логики.
	grpcSrv, err := grpcserver.New(grpcserver.Handlers{
		Create:         creategrpc.New(createTrip),
		Get:            getgrpc.New(getTrip),
		Finish:         finishgrpc.New(finishTrip),
		AddPosition:    addpositiongrpc.New(addPosition),
		ListPositions:  listpositionsgrpc.New(listPositions),
		WatchPositions: watchpositionsgrpc.New(getTrip, posHub),
	}, providers.Tracer, providers.Meter, providers.Propagator, logger)
	if err != nil {
		_ = pushClient.Close()
		pool.Close()
		return nil, err
	}

	// Порядок из ТЗ: Recover → Tracing → Logging → Metrics → роутер.
	// Logging стоит внутри Tracing, поэтому в его записи есть trace_id.
	handler := middleware.Recover(logger)(
		middleware.Tracing(providers.Tracer, providers.Propagator, routes)(
			middleware.Logging(logger)(
				metrics(
					routes,
				),
			),
		),
	)

	server := &http.Server{
		Addr:              cfg.Addr,
		Handler:           handler,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
	}

	return &Container{
		Server:     server,
		GRPCServer: grpcSrv,
		Logger:     logger,
		Positions:  positionsSvc,
		Consumer:   kafkaConsumer,
		pool:       pool,
		push:       pushClient,
		producer:   kafkaProducer,
		posHub:     posHub,
		telemetry:  providers,
	}, nil
}

// CloseStreams закрывает все открытые потоки WatchTripPositions, чтобы
// GRPCServer.GracefulStop не ждал бесконечно подключённых подписчиков.
func (c *Container) CloseStreams() {
	c.posHub.Close()
}

// Close освобождает ресурсы. Вызывать после Server.Shutdown, GRPCServer.GracefulStop и Positions.Stop.
//
// Сначала телеметрия, потом пул: при остановке SDK дописывает накопленные
// спаны и делает последний сбор метрик, а gauge tripgo.trips.active для
// этого ходит в БД. Закрой пул раньше — последний сбор упадёт с ошибкой.
func (c *Container) Close(ctx context.Context) error {
	c.producer.Close()
	pushErr := c.push.Close()
	telErr := c.telemetry.Shutdown(ctx)
	c.pool.Close()
	if pushErr != nil {
		pushErr = fmt.Errorf("push client close: %w", pushErr)
	}
	if telErr != nil {
		telErr = fmt.Errorf("telemetry shutdown: %w", telErr)
	}
	return errors.Join(pushErr, telErr)
}
