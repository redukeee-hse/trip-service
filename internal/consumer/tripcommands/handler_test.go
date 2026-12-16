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

type testCommandPoint struct {
	Latitude  *float64 `json:"latitude,omitempty"`
	Longitude *float64 `json:"longitude,omitempty"`
}

type testCommandPayload struct {
	CommandID  string            `json:"command_id,omitempty"`
	UserID     string            `json:"user_id,omitempty"`
	DriverID   string            `json:"driver_id,omitempty"`
	StartPoint *testCommandPoint `json:"start_point,omitempty"`
	EndPoint   *testCommandPoint `json:"end_point,omitempty"`
	Price      *int64            `json:"price,omitempty"`
	IssuedAt   string            `json:"issued_at,omitempty"`
	ExtraField string            `json:"extra_field,omitempty"`
}

func ptr[T any](v T) *T { return &v }

func validMessage(t *testing.T, cmdID, userID, driverID uuid.UUID) kafka.Message {
	t.Helper()
	body, err := json.Marshal(testCommandPayload{
		CommandID:  cmdID.String(),
		UserID:     userID.String(),
		DriverID:   driverID.String(),
		StartPoint: &testCommandPoint{Latitude: ptr(59.9398), Longitude: ptr(30.3146)},
		EndPoint:   &testCommandPoint{Latitude: ptr(59.9290), Longitude: ptr(30.3626)},
		Price:      ptr(int64(1450)),
		IssuedAt:   time.Now().UTC().Format(time.RFC3339),
		ExtraField: "ignored",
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

func TestHandler_Handle_MissingRequiredFieldsGoToDLQ(t *testing.T) {
	t.Parallel()

	base := func() testCommandPayload {
		return testCommandPayload{
			CommandID:  uuid.NewString(),
			UserID:     uuid.NewString(),
			DriverID:   uuid.NewString(),
			StartPoint: &testCommandPoint{Latitude: ptr(59.93), Longitude: ptr(30.31)},
			EndPoint:   &testCommandPoint{Latitude: ptr(59.92), Longitude: ptr(30.36)},
			Price:      ptr(int64(1450)),
			IssuedAt:   time.Now().UTC().Format(time.RFC3339),
		}
	}

	cases := []struct {
		name   string
		mutate func(p *testCommandPayload)
	}{
		{name: "missing price", mutate: func(p *testCommandPayload) { p.Price = nil }},
		{name: "missing issued_at", mutate: func(p *testCommandPayload) { p.IssuedAt = "" }},
		{name: "missing start latitude", mutate: func(p *testCommandPayload) { p.StartPoint.Latitude = nil }},
		{name: "missing start longitude", mutate: func(p *testCommandPayload) { p.StartPoint.Longitude = nil }},
		{name: "missing end latitude", mutate: func(p *testCommandPayload) { p.EndPoint.Latitude = nil }},
		{name: "missing end longitude", mutate: func(p *testCommandPayload) { p.EndPoint.Longitude = nil }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctrl := gomock.NewController(t)
			tx := NewMocktxManager(ctrl)
			cmds := NewMockcommandRepository(ctrl)
			creator := NewMocktripCreator(ctrl)
			dlq := NewMockdlqPublisher(ctrl)
			metrics := NewMockcommandMetrics(ctrl)

			payload := base()
			tc.mutate(&payload)
			raw, err := json.Marshal(payload)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}

			dlq.EXPECT().
				PublishDLQ(gomock.Any(), "trip.commands.v1.dlq", gomock.Any(), "invalid_payload", gomock.Any()).
				Return(nil)
			metrics.EXPECT().CommandConsumed(gomock.Any(), tripcommands.ResultDLQ)

			h := tripcommands.New(tx, cmds, creator, dlq, "trip.commands.v1.dlq", metrics, slog.New(slog.DiscardHandler))
			if err := h.Handle(context.Background(), kafka.Message{Topic: testCommandsTopic, Value: raw}); err != nil {
				t.Fatalf("Handle: %v", err)
			}
		})
	}
}

func TestHandler_Handle_ZeroPriceAndZeroCoordsAllowed(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	tx := NewMocktxManager(ctrl)
	cmds := NewMockcommandRepository(ctrl)
	creator := NewMocktripCreator(ctrl)
	dlq := NewMockdlqPublisher(ctrl)
	metrics := NewMockcommandMetrics(ctrl)

	cmdID, userID, driverID, tripID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	raw, err := json.Marshal(testCommandPayload{
		CommandID:  cmdID.String(),
		UserID:     userID.String(),
		DriverID:   driverID.String(),
		StartPoint: &testCommandPoint{Latitude: ptr(0.0), Longitude: ptr(0.0)},
		EndPoint:   &testCommandPoint{Latitude: ptr(0.0), Longitude: ptr(0.0)},
		Price:      ptr(int64(0)),
		IssuedAt:   time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	runInTx(tx)
	gomock.InOrder(
		cmds.EXPECT().CommandProcessed(gomock.Any(), cmdID).Return(false, nil),
		creator.EXPECT().Execute(gomock.Any(), gomock.Any(), nil).Return(trip.Trip{ID: tripID}, true, nil),
		cmds.EXPECT().RecordCommand(gomock.Any(), cmdID, tripID).Return(true, nil),
		metrics.EXPECT().CommandConsumed(gomock.Any(), tripcommands.ResultOK),
	)

	h := tripcommands.New(tx, cmds, creator, dlq, "trip.commands.v1.dlq", metrics, slog.New(slog.DiscardHandler))
	if err := h.Handle(context.Background(), kafka.Message{Topic: testCommandsTopic, Value: raw}); err != nil {
		t.Fatalf("Handle: %v", err)
	}
}
