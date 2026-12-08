package addposition_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/addposition"
)

func TestHandler_AddPosition(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	validReq := &tripv1.AddPositionRequest{
		TripId:      id.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 59.93, Longitude: 30.31},
		RecordedAt:  timestamppb.New(now),
	}

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockpositionAdder(ctrl)
		uc.EXPECT().Execute(gomock.Any(), id, trip.Coordinates{Latitude: 59.93, Longitude: 30.31}, now).
			Return(trip.Position{ID: 7, TripID: id, Coordinates: trip.Coordinates{Latitude: 59.93, Longitude: 30.31}, RecordedAt: now}, nil)

		resp, err := addposition.New(uc).Handle(context.Background(), validReq)
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
		if resp.GetId() != 7 || resp.GetTripId() != id.String() {
			t.Errorf("unexpected resp: %+v", resp)
		}
	})

	t.Run("invalid request", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		h := addposition.New(NewMockpositionAdder(ctrl))
		for _, req := range []*tripv1.AddPositionRequest{
			nil,
			{TripId: "bad"},
			{TripId: id.String()},
			{TripId: id.String(), Coordinates: &tripv1.Coordinates{}},
		} {
			if _, err := h.Handle(context.Background(), req); status.Code(err) != codes.InvalidArgument {
				t.Errorf("code = %v, want InvalidArgument", status.Code(err))
			}
		}
	})

	t.Run("errors mapping", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			err  error
			code codes.Code
		}{
			{&trip.ValidationError{Field: "recorded_at", Reason: "future"}, codes.InvalidArgument},
			{trip.ErrTripNotFound, codes.NotFound},
			{trip.ErrTripCompleted, codes.FailedPrecondition},
			{errors.New("db error"), codes.Internal},
		} {
			ctrl := gomock.NewController(t)
			uc := NewMockpositionAdder(ctrl)
			uc.EXPECT().Execute(gomock.Any(), id, gomock.Any(), now).Return(trip.Position{}, tc.err)
			_, err := addposition.New(uc).Handle(context.Background(), validReq)
			if status.Code(err) != tc.code {
				t.Errorf("code = %v, want %v", status.Code(err), tc.code)
			}
		}
	})
}
