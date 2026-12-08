package tripcommands_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/redukeee-hse/avitoService/internal/consumer/tripcommands"
	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	"github.com/redukeee-hse/avitoService/internal/infra/kafka"
)

const testCommandsTopic = "trip.commands.v1"

func runInTx(tx *MocktxManager) {
	tx.EXPECT().
		Do(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		}).
		Times(1)
}

func validMessage(t *testing.T, cmdID, userID, driverID uuid.UUID) kafka.Message {
	t.Helper()
	type point struct {
		Lat float64 `json:"latitude"`
		Lon float64 `json:"longitude"`
	}
	body, err := json.Marshal(map[string]any{
		"command_id":  cmdID.String(),
		"user_id":     userID.String(),
		"driver_id":   driverID.String(),
		"start_point": point{Lat: 59.9398, Lon: 30.3146},
		"end_point":   point{Lat: 59.9290, Lon: 30.3626},
		"price":       1450,
		"issued_at":   time.Now().UTC().Format(time.RFC3339),
		"extra_field": "ignored",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return kafka.Message{
		Topic:     testCommandsTopic,
		Partition: 1,
		Offset:    42,
		Key:       []byte(driverID.String()),
		Value:     body,
	}
}

func TestHandler_Handle_Success(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	tx := NewMocktxManager(ctrl)
	cmds := NewMockcommandRepository(ctrl)
	creator := NewMocktripCreator(ctrl)
	dlq := NewMockdlqPublisher(ctrl)
	metrics := NewMockcommandMetrics(ctrl)

	cmdID, userID, driverID, tripID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	msg := validMessage(t, cmdID, userID, driverID)

	runInTx(tx)
	gomock.InOrder(
		cmds.EXPECT().CommandProcessed(gomock.Any(), cmdID).Return(false, nil),
		creator.EXPECT().Execute(gomock.Any(), gomock.Any(), nil).Return(trip.Trip{ID: tripID}, true, nil),
		cmds.EXPECT().RecordCommand(gomock.Any(), cmdID, tripID).Return(true, nil),
		metrics.EXPECT().CommandConsumed(gomock.Any(), tripcommands.ResultOK),
	)

	h := tripcommands.New(tx, cmds, creator, dlq, "trip.commands.v1.dlq", metrics, slog.New(slog.DiscardHandler))
	if err := h.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}
}

func TestHandler_Handle_DuplicateCommand(t *testing.T) {
	t.Parallel()

	t.Run("detected before create", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		tx := NewMocktxManager(ctrl)
		cmds := NewMockcommandRepository(ctrl)
		creator := NewMocktripCreator(ctrl)
		dlq := NewMockdlqPublisher(ctrl)
		metrics := NewMockcommandMetrics(ctrl)

		cmdID, userID, driverID := uuid.New(), uuid.New(), uuid.New()
		msg := validMessage(t, cmdID, userID, driverID)

		runInTx(tx)
		cmds.EXPECT().CommandProcessed(gomock.Any(), cmdID).Return(true, nil)
		metrics.EXPECT().CommandConsumed(gomock.Any(), tripcommands.ResultDuplicate)

		h := tripcommands.New(tx, cmds, creator, dlq, "trip.commands.v1.dlq", metrics, slog.New(slog.DiscardHandler))
		if err := h.Handle(context.Background(), msg); err != nil {
			t.Fatalf("Handle: %v", err)
		}
	})

	t.Run("detected on RecordCommand conflict", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		tx := NewMocktxManager(ctrl)
		cmds := NewMockcommandRepository(ctrl)
		creator := NewMocktripCreator(ctrl)
		dlq := NewMockdlqPublisher(ctrl)
		metrics := NewMockcommandMetrics(ctrl)

		cmdID, userID, driverID, tripID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
		msg := validMessage(t, cmdID, userID, driverID)

		runInTx(tx)
		cmds.EXPECT().CommandProcessed(gomock.Any(), cmdID).Return(false, nil)
		creator.EXPECT().Execute(gomock.Any(), gomock.Any(), nil).Return(trip.Trip{ID: tripID}, true, nil)
		cmds.EXPECT().RecordCommand(gomock.Any(), cmdID, tripID).Return(false, nil)
		metrics.EXPECT().CommandConsumed(gomock.Any(), tripcommands.ResultDuplicate)

		h := tripcommands.New(tx, cmds, creator, dlq, "trip.commands.v1.dlq", metrics, slog.New(slog.DiscardHandler))
		if err := h.Handle(context.Background(), msg); err != nil {
			t.Fatalf("Handle: %v", err)
		}
	})
}

func TestHandler_Handle_BrokenMessageGoesToDLQ(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	tx := NewMocktxManager(ctrl)
	cmds := NewMockcommandRepository(ctrl)
	creator := NewMocktripCreator(ctrl)
	dlq := NewMockdlqPublisher(ctrl)
	metrics := NewMockcommandMetrics(ctrl)

	broken := kafka.Message{
		Topic:     testCommandsTopic,
		Partition: 0,
		Offset:    7,
		Value:     []byte("{not-json"),
	}

	dlq.EXPECT().
		PublishDLQ(gomock.Any(), "trip.commands.v1.dlq", gomock.Any(), "invalid_payload", gomock.Any()).
		Return(nil)
	metrics.EXPECT().CommandConsumed(gomock.Any(), tripcommands.ResultDLQ)

	h := tripcommands.New(tx, cmds, creator, dlq, "trip.commands.v1.dlq", metrics, slog.New(slog.DiscardHandler))
	if err := h.Handle(context.Background(), broken); err != nil {
		t.Fatalf("Handle broken message must return nil after DLQ so offset commits, got %v", err)
	}
}

func TestHandler_Handle_DriverBusyGoesToDLQ(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	tx := NewMocktxManager(ctrl)
	cmds := NewMockcommandRepository(ctrl)
	creator := NewMocktripCreator(ctrl)
	dlq := NewMockdlqPublisher(ctrl)
	metrics := NewMockcommandMetrics(ctrl)

	cmdID, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	msg := validMessage(t, cmdID, userID, driverID)

	runInTx(tx)
	cmds.EXPECT().CommandProcessed(gomock.Any(), cmdID).Return(false, nil)
	creator.EXPECT().Execute(gomock.Any(), gomock.Any(), nil).Return(trip.Trip{}, false, trip.ErrDriverBusy)
	dlq.EXPECT().
		PublishDLQ(gomock.Any(), "trip.commands.v1.dlq", gomock.Any(), "create_trip_failed", gomock.Any()).
		Return(nil)
	metrics.EXPECT().CommandConsumed(gomock.Any(), tripcommands.ResultDLQ)

	h := tripcommands.New(tx, cmds, creator, dlq, "trip.commands.v1.dlq", metrics, slog.New(slog.DiscardHandler))
	if err := h.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}
}

func TestHandler_Handle_DLQPublishFailureReturnsError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	tx := NewMocktxManager(ctrl)
	cmds := NewMockcommandRepository(ctrl)
	creator := NewMocktripCreator(ctrl)
	dlq := NewMockdlqPublisher(ctrl)
	metrics := NewMockcommandMetrics(ctrl)

	broken := kafka.Message{Topic: testCommandsTopic, Value: []byte("{bad")}
	dlq.EXPECT().
		PublishDLQ(gomock.Any(), "trip.commands.v1.dlq", gomock.Any(), "invalid_payload", gomock.Any()).
		Return(errors.New("kafka down"))

	h := tripcommands.New(tx, cmds, creator, dlq, "trip.commands.v1.dlq", metrics, slog.New(slog.DiscardHandler))
	if err := h.Handle(context.Background(), broken); err == nil {
		t.Fatal("expected error when DLQ publish fails so offset is not committed")
	}
}
