package get_test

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
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/get"
)

func TestHandler_GetTrip(t *testing.T) {
	t.Parallel()

	id := uuid.New()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMocktripGetter(ctrl)
		uc.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{ID: id, Status: trip.StatusActive}, nil)

		resp, err := get.New(uc).Handle(context.Background(), &tripv1.GetTripRequest{TripId: id.String()})
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
		if resp.GetId() != id.String() {
			t.Errorf("id = %q, want %q", resp.GetId(), id)
		}
	})

	t.Run("invalid id", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		h := get.New(NewMocktripGetter(ctrl))
		if _, err := h.Handle(context.Background(), &tripv1.GetTripRequest{TripId: "bad"}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("code = %v, want InvalidArgument", status.Code(err))
		}
	})

	t.Run("not found and internal", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			err  error
			code codes.Code
		}{
			{trip.ErrTripNotFound, codes.NotFound},
			{errors.New("db error"), codes.Internal},
		} {
			ctrl := gomock.NewController(t)
			uc := NewMocktripGetter(ctrl)
			uc.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{}, tc.err)
			_, err := get.New(uc).Handle(context.Background(), &tripv1.GetTripRequest{TripId: id.String()})
			if status.Code(err) != tc.code {
				t.Errorf("code = %v, want %v", status.Code(err), tc.code)
			}
		}
	})
}
