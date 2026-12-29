package listpositions

import (
	"context"

	"github.com/google/uuid"

	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/domainerror"
	"github.com/redukeee-hse/avitoService/internal/grpc/tripproto"
)

type Handler struct {
	usecase positionLister
}

func New(usecase positionLister) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	if req == nil {
		return nil, domainerror.InvalidArgument("request is required")
	}
	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return nil, domainerror.InvalidArgument("invalid trip_id")
	}

	positions, err := h.usecase.Execute(ctx, tripID)
	if err != nil {
		return nil, domainerror.Handle(ctx, err)
	}
	out := make([]*tripv1.Position, 0, len(positions))
	for _, p := range positions {
		out = append(out, tripproto.PositionToProto(p))
	}
	return &tripv1.ListPositionsResponse{Positions: out}, nil
}
