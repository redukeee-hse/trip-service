package create_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/create"
)

func TestHandler_CreateTrip(t *testing.T) {
	t.Parallel()

	userID := uuid.New()
	driverID := uuid.New()
	tripID := uuid.New()
	validReq := &tripv1.CreateTripRequest{
		UserId:     userID.String(),
		DriverId:   driverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: 59.93, Longitude: 30.31},
		EndPoint:   &tripv1.Coordinates{Latitude: 59.92, Longitude: 30.36},
		Price:      1450,
	}

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMocktripCreator(ctrl)
		uc.EXPECT().Execute(gomock.Any(), gomock.Any(), nil).Return(trip.Trip{
			ID:         tripID,
			UserID:     userID,
			DriverID:   driverID,
			StartPoint: trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
			EndPoint:   trip.Coordinates{Latitude: 59.92, Longitude: 30.36},
			Price:      1450,
			Status:     trip.StatusActive,
			StartedAt:  time.Now().UTC(),
		}, true, nil)

		resp, err := create.New(uc).Handle(context.Background(), validReq)
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
		if resp.GetId() != tripID.String() || resp.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE {
			t.Errorf("unexpected resp: %+v", resp)
		}
	})

	t.Run("invalid request", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		h := create.New(NewMocktripCreator(ctrl))

		for _, req := range []*tripv1.CreateTripRequest{
			nil,
			{UserId: "bad"},
			{UserId: userID.String(), DriverId: "bad"},
			{UserId: userID.String(), DriverId: driverID.String()},
			{UserId: userID.String(), DriverId: driverID.String(), StartPoint: &tripv1.Coordinates{}},
		} {
			_, err := h.Handle(context.Background(), req)
			if status.Code(err) != codes.InvalidArgument {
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
			{&trip.ValidationError{Field: "price", Reason: "must be >= 0"}, codes.InvalidArgument},
			{trip.ErrDriverBusy, codes.AlreadyExists},
			{errors.New("db down"), codes.Internal},
		} {
			ctrl := gomock.NewController(t)
			uc := NewMocktripCreator(ctrl)
			uc.EXPECT().Execute(gomock.Any(), gomock.Any(), nil).Return(trip.Trip{}, false, tc.err)
			_, err := create.New(uc).Handle(context.Background(), validReq)
			if status.Code(err) != tc.code {
				t.Errorf("err %v -> code %v, want %v", tc.err, status.Code(err), tc.code)
			}
		}
	})
}
