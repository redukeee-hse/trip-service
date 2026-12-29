// Package tripcommands обрабатывает входящие команды CreateTripCommand
// из топика trip.commands.v1 (идемпотентно, с отправкой ошибок в DLQ).
package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	"github.com/redukeee-hse/avitoService/internal/infra/kafka"
)

const (
	ResultOK        = "ok"
	ResultDuplicate = "duplicate"
	ResultDLQ       = "dlq"
)

var errDuplicateCommand = errors.New("duplicate command")

// CreateTripCommand — JSON-контракт сообщения из contracts/events/README.md.
// Неизвестные поля игнорируются стандартным json.Unmarshal.
type CreateTripCommand struct {
	CommandID  string         `json:"command_id"`
	UserID     string         `json:"user_id"`
	DriverID   string         `json:"driver_id"`
	StartPoint *commandCoords `json:"start_point"`
	EndPoint   *commandCoords `json:"end_point"`
	Price      *int64         `json:"price"`
	IssuedAt   *time.Time     `json:"issued_at"`
}

type commandCoords struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

// Handler обрабатывает команды создания поездки из Kafka.
type Handler struct {
	tx       txManager
	commands commandRepository
	creator  tripCreator
	dlq      dlqPublisher
	dlqTopic string
	metrics  commandMetrics
	log      *slog.Logger
}

func New(
	tx txManager,
	commands commandRepository,
	creator tripCreator,
	dlq dlqPublisher,
	dlqTopic string,
	metrics commandMetrics,
	log *slog.Logger,
) *Handler {
	return &Handler{
		tx:       tx,
		commands: commands,
		creator:  creator,
		dlq:      dlq,
		dlqTopic: dlqTopic,
		metrics:  metrics,
		log:      log,
	}
}

// Handle обрабатывает одно сообщение из trip.commands.v1.
// Возврат nil означает, что оффсет можно коммитить (успех, дубль или отправка в DLQ).
// Возврат ошибки означает, что даже в DLQ отправить не удалось — оффсет не коммитится.
func (h *Handler) Handle(ctx context.Context, msg kafka.Message) error {
	commandID, in, err := parseCommand(msg.Value)
	if err != nil {
		return h.sendToDLQ(ctx, msg, "invalid_payload", err)
	}
	err = h.tx.Do(ctx, func(ctx context.Context) error {
		processed, err := h.commands.CommandProcessed(ctx, commandID)
		if err != nil {
			return fmt.Errorf("check command processed: %w", err)
		}
		if processed {
			return errDuplicateCommand
		}
		created, _, err := h.creator.Execute(ctx, in, nil)
		if err != nil {
			return fmt.Errorf("create trip: %w", err)
		}
		inserted, err := h.commands.RecordCommand(ctx, commandID, created.ID)
		if err != nil {
			return fmt.Errorf("record command: %w", err)
		}
		if !inserted {
			return errDuplicateCommand
		}
		return nil
	})
	if errors.Is(err, errDuplicateCommand) {
		h.metrics.CommandConsumed(ctx, ResultDuplicate)
		return nil
	}
	if err != nil {
		return h.sendToDLQ(ctx, msg, "create_trip_failed", err)
	}
	h.metrics.CommandConsumed(ctx, ResultOK)
	return nil
}

// sendToDLQ отправляет сообщение в DLQ, логирует Error и крутит метрику result=dlq.
func (h *Handler) sendToDLQ(ctx context.Context, msg kafka.Message, reason string, cause error) error {
	if err := h.dlq.PublishDLQ(ctx, h.dlqTopic, kafka.DLQRecord(msg), reason, cause); err != nil {
		return fmt.Errorf("publish to dlq: %w", err)
	}
	h.metrics.CommandConsumed(ctx, ResultDLQ)
	h.log.ErrorContext(ctx, "command sent to dlq",
		slog.String("topic", msg.Topic),
		slog.Int("partition", int(msg.Partition)),
		slog.Int64("offset", msg.Offset),
		slog.String("reason", reason),
		slog.Any("error", cause))
	return nil
}

// parseCommand разбирает JSON команды и проверяет обязательные поля.
func parseCommand(data []byte) (uuid.UUID, trip.Trip, error) {
	var cmd CreateTripCommand
	if err := json.Unmarshal(data, &cmd); err != nil {
		return uuid.Nil, trip.Trip{}, fmt.Errorf("unmarshal command: %w", err)
	}
	commandID, err := uuid.Parse(cmd.CommandID)
	if err != nil {
		return uuid.Nil, trip.Trip{}, fmt.Errorf("invalid command_id: %w", err)
	}
	userID, err := uuid.Parse(cmd.UserID)
	if err != nil {
		return uuid.Nil, trip.Trip{}, fmt.Errorf("invalid user_id: %w", err)
	}
	driverID, err := uuid.Parse(cmd.DriverID)
	if err != nil {
		return uuid.Nil, trip.Trip{}, fmt.Errorf("invalid driver_id: %w", err)
	}
	if cmd.StartPoint == nil || cmd.StartPoint.Latitude == nil || cmd.StartPoint.Longitude == nil {
		return uuid.Nil, trip.Trip{}, errors.New("start_point latitude and longitude are required")
	}
	if cmd.EndPoint == nil || cmd.EndPoint.Latitude == nil || cmd.EndPoint.Longitude == nil {
		return uuid.Nil, trip.Trip{}, errors.New("end_point latitude and longitude are required")
	}
	if cmd.Price == nil {
		return uuid.Nil, trip.Trip{}, errors.New("price is required")
	}
	if cmd.IssuedAt == nil || cmd.IssuedAt.IsZero() {
		return uuid.Nil, trip.Trip{}, errors.New("issued_at is required")
	}
	return commandID, trip.Trip{
		UserID:     userID,
		DriverID:   driverID,
		StartPoint: trip.Coordinates{Latitude: *cmd.StartPoint.Latitude, Longitude: *cmd.StartPoint.Longitude},
		EndPoint:   trip.Coordinates{Latitude: *cmd.EndPoint.Latitude, Longitude: *cmd.EndPoint.Longitude},
		Price:      *cmd.Price,
	}, nil
}
