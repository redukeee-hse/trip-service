package listpositions_test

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
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/listpositions"
)

func TestHandler_ListPositions(t *testing.T) {
	t.Parallel()

	id := uuid.New()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		uc := NewMockpositionLister(ctrl)
		uc.EXPECT().Execute(gomock.Any(), id).Return([]trip.Position{
			{ID: 1, TripID: id, Coordinates: trip.Coordinates{Latitude: 59.93, Longitude: 30.31}, RecordedAt: time.Now().UTC()},
		}, nil)

		resp, err := listpositions.New(uc).Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: id.String()})
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
		if len(resp.GetPositions()) != 1 || resp.GetPositions()[0].GetId() != 1 {
			t.Errorf("unexpected resp: %+v", resp)
		}
	})

	t.Run("invalid id", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		h := listpositions.New(NewMockpositionLister(ctrl))
		if _, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: "bad"}); status.Code(err) != codes.InvalidArgument {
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
			uc := NewMockpositionLister(ctrl)
			uc.EXPECT().Execute(gomock.Any(), id).Return(nil, tc.err)
			_, err := listpositions.New(uc).Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: id.String()})
			if status.Code(err) != tc.code {
				t.Errorf("code = %v, want %v", status.Code(err), tc.code)
			}
		}
	})
}
