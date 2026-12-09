package finish_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/finish"
)

func TestHandler_FinishTrip(t *testing.T) {
	t.Parallel()

	id := uuid.New()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMocktripFinisher(ctrl)
		uc.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{ID: id, Status: trip.StatusCompleted}, nil)

		resp, err := finish.New(uc).Handle(context.Background(), &tripv1.FinishTripRequest{TripId: id.String()})
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
		if resp.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED {
			t.Errorf("status = %v, want COMPLETED", resp.GetStatus())
		}
	})

	t.Run("invalid id", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		h := finish.New(NewMocktripFinisher(ctrl))
		if _, err := h.Handle(context.Background(), &tripv1.FinishTripRequest{TripId: "bad"}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("code = %v, want InvalidArgument", status.Code(err))
		}
	})

	t.Run("errors mapping", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			err  error
			code codes.Code
		}{
			{trip.ErrTripNotFound, codes.NotFound},
			{trip.ErrTripCompleted, codes.FailedPrecondition},
			{errors.New("db error"), codes.Internal},
		} {
			ctrl := gomock.NewController(t)
			uc := NewMocktripFinisher(ctrl)
			uc.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{}, tc.err)
			_, err := finish.New(uc).Handle(context.Background(), &tripv1.FinishTripRequest{TripId: id.String()})
			if status.Code(err) != tc.code {
				t.Errorf("code = %v, want %v", status.Code(err), tc.code)
			}
		}
	})
}
