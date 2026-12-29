package finish

import (
	"context"

	"github.com/google/uuid"

	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/domainerror"
	"github.com/redukeee-hse/avitoService/internal/grpc/tripproto"
)

type Handler struct {
	usecase tripFinisher
}

func New(usecase tripFinisher) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	if req == nil {
		return nil, domainerror.InvalidArgument("request is required")
	}
	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return nil, domainerror.InvalidArgument("invalid trip_id")
	}

	t, err := h.usecase.Execute(ctx, tripID)
	if err != nil {
		return nil, domainerror.Handle(ctx, err)
	}
	return tripproto.TripToProto(t), nil
}
