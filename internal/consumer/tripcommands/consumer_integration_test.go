//go:build integration

package tripcommands_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredpanda "github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/redukeee-hse/avitoService/internal/consumer/tripcommands"
	"github.com/redukeee-hse/avitoService/internal/infra/kafka"
	"github.com/redukeee-hse/avitoService/internal/infra/postgres/transaction"
	"github.com/redukeee-hse/avitoService/internal/infra/telemetry"
	triprepo "github.com/redukeee-hse/avitoService/internal/repository/trip"
	createuc "github.com/redukeee-hse/avitoService/internal/usecase/trip/create"
)

func TestConsumer_CreateTripEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// 1. PostgreSQL + миграции
	pgContainer, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("tripgo"),
		tcpostgres.WithUsername("tripgo"),
		tcpostgres.WithPassword("tripgo"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pgContainer) })

	dsn, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("postgres dsn: %v", err)
	}
	if err := runMigrations(dsn); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	// 2. Redpanda (Kafka) + топики
	rpContainer, err := tcredpanda.Run(ctx, "docker.redpanda.com/redpandadata/redpanda:v24.2.11")
	if err != nil {
		t.Fatalf("start redpanda: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(rpContainer) })

	broker, err := rpContainer.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatalf("redpanda broker: %v", err)
	}

	commandsTopic := "trip.commands.v1." + uuid.NewString()[:8]
	dlqTopic := commandsTopic + ".dlq"
	eventsTopic := "trip.events.v1." + uuid.NewString()[:8]
	group := "trip-service-it-" + uuid.NewString()[:8]

	adminClient, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatalf("admin kgo client: %v", err)
	}
	t.Cleanup(adminClient.Close)
	adm := kadm.NewClient(adminClient)
	if _, err := adm.CreateTopics(ctx, 1, 1, nil, commandsTopic, dlqTopic, eventsTopic); err != nil {
		t.Fatalf("create topics: %v", err)
	}

	// 3. Собираем реальные компоненты: repo → createuc → handler → kafka.Consumer
	tx := transaction.New(pool)
	repo := triprepo.New(tx, 3*time.Second)
	mp := noop.NewMeterProvider()
	tp := tracenoop.NewTracerProvider()
	prop := propagation.TraceContext{}
	log := slog.New(slog.DiscardHandler)

	tripMetrics, err := telemetry.NewTripMetrics(mp)
	if err != nil {
		t.Fatalf("NewTripMetrics: %v", err)
	}
	kafkaMetrics, err := telemetry.NewKafkaMetrics(mp)
	if err != nil {
		t.Fatalf("NewKafkaMetrics: %v", err)
	}
	producer, err := kafka.NewProducer([]string{broker}, eventsTopic, kafkaMetrics, tp, prop)
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	t.Cleanup(producer.Close)

	creator := createuc.New(tx, repo, repo, time.Now, tripMetrics, log)
	handler := tripcommands.New(tx, repo, creator, producer, dlqTopic, kafkaMetrics, log)
	consumer, err := kafka.NewConsumer([]string{broker}, commandsTopic, group, handler, tp, prop, log)
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	consumer.Start()
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = consumer.Stop(stopCtx)
	})

	// 4. Отправляем в топик: валидную команду, дубль с тем же command_id, битое сообщение и вторую валидную.
	cmdID1, userID1, driverID1 := uuid.New(), uuid.New(), uuid.New()
	cmdID2, userID2, driverID2 := uuid.New(), uuid.New(), uuid.New()

	payload1 := mustMarshalCommand(t, cmdID1, userID1, driverID1)
	payload2 := mustMarshalCommand(t, cmdID2, userID2, driverID2)

	records := []*kgo.Record{
		{Topic: commandsTopic, Key: []byte(driverID1.String()), Value: payload1},
		{Topic: commandsTopic, Key: []byte(driverID1.String()), Value: payload1}, // дубль
		{Topic: commandsTopic, Key: []byte("bad"), Value: []byte("{broken-json")},
		{Topic: commandsTopic, Key: []byte(driverID2.String()), Value: payload2},
	}
	if err := adminClient.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("produce commands: %v", err)
	}

	// 5. Ждём появления обеих поездок в PostgreSQL (и проверяем, что дубль не создал третью).
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips").Scan(&count); err == nil && count == 2 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}

	var tripsCount, cmdsCount int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips").Scan(&tripsCount); err != nil {
		t.Fatalf("count trips: %v", err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM processed_commands").Scan(&cmdsCount); err != nil {
		t.Fatalf("count processed_commands: %v", err)
	}
	if tripsCount != 2 || cmdsCount != 2 {
		t.Fatalf("trips=%d, processed_commands=%d, want 2 and 2", tripsCount, cmdsCount)
	}

	// 6. Конкурентный дубль одного command_id (имитация одновременной доставки из разных партиций):
	// оба вызова должны завершиться без ошибки и без попадания в DLQ, создав ровно 1 поездку.
	cmdID3, userID3, driverID3 := uuid.New(), uuid.New(), uuid.New()
	payload3 := mustMarshalCommand(t, cmdID3, userID3, driverID3)
	dupMsg := kafka.Message{
		Topic:     commandsTopic,
		Partition: 0,
		Offset:    100,
		Key:       []byte(driverID3.String()),
		Value:     payload3,
	}

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- handler.Handle(ctx, dupMsg)
		}()
	}
	wg.Wait()
	close(errs)
	for herr := range errs {
		if herr != nil {
			t.Fatalf("concurrent duplicate Handle returned error: %v", herr)
		}
	}

	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", driverID3).Scan(&tripsCount); err != nil {
		t.Fatalf("count trips for driverID3: %v", err)
	}
	if tripsCount != 1 {
		t.Fatalf("concurrent duplicate created %d trips, want 1", tripsCount)
	}
}

func mustMarshalCommand(t *testing.T, cmdID, userID, driverID uuid.UUID) []byte {
	t.Helper()
	b, err := json.Marshal(testCommandPayload{
		CommandID:  cmdID.String(),
		UserID:     userID.String(),
		DriverID:   driverID.String(),
		StartPoint: &testCommandPoint{Latitude: ptr(59.9398), Longitude: ptr(30.3146)},
		EndPoint:   &testCommandPoint{Latitude: ptr(59.9290), Longitude: ptr(30.3626)},
		Price:      ptr(int64(1450)),
		IssuedAt:   time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	return b
}

func runMigrations(dsn string) error {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse dsn: %w", err)
	}
	db := stdlib.OpenDB(*cfg.ConnConfig)
	defer func() { _ = db.Close() }()
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("set dialect: %w", err)
	}
	goose.SetLogger(goose.NopLogger())
	_, file, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(file), "..", "..", "..", "migrations")
	return goose.Up(db, dir)
}
