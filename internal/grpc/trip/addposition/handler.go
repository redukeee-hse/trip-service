package addposition

import (
	"context"

	"github.com/google/uuid"

	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/domainerror"
	"github.com/redukeee-hse/avitoService/internal/grpc/tripproto"
)

type Handler struct {
	usecase positionAdder
}

func New(usecase positionAdder) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	if req == nil {
		return nil, domainerror.InvalidArgument("request is required")
	}
	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return nil, domainerror.InvalidArgument("invalid trip_id")
	}
	coords, err := tripproto.CoordsFromProto(req.GetCoordinates())
	if err != nil {
		return nil, domainerror.InvalidArgument("coordinates are required")
	}
	ts := req.GetRecordedAt()
	if ts == nil || !ts.IsValid() {
		return nil, domainerror.InvalidArgument("recorded_at is required")
	}

	pos, err := h.usecase.Execute(ctx, tripID, coords, ts.AsTime().UTC())
	if err != nil {
		return nil, domainerror.Handle(ctx, err)
	}
	return tripproto.PositionToProto(pos), nil
}
