package create

import (
	"context"

	"github.com/google/uuid"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/domainerror"
	"github.com/redukeee-hse/avitoService/internal/grpc/tripproto"
)

type Handler struct {
	usecase tripCreator
}

func New(usecase tripCreator) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	if req == nil {
		return nil, domainerror.InvalidArgument("request is required")
	}
	userID, err := uuid.Parse(req.GetUserId())
	if err != nil {
		return nil, domainerror.InvalidArgument("invalid user_id")
	}
	driverID, err := uuid.Parse(req.GetDriverId())
	if err != nil {
		return nil, domainerror.InvalidArgument("invalid driver_id")
	}
	startPoint, err := tripproto.CoordsFromProto(req.GetStartPoint())
	if err != nil {
		return nil, domainerror.InvalidArgument("start_point is required")
	}
	endPoint, err := tripproto.CoordsFromProto(req.GetEndPoint())
	if err != nil {
		return nil, domainerror.InvalidArgument("end_point is required")
	}

	in := trip.Trip{
		UserID:     userID,
		DriverID:   driverID,
		StartPoint: startPoint,
		EndPoint:   endPoint,
		Price:      req.GetPrice(),
	}
	t, _, err := h.usecase.Execute(ctx, in, nil)
	if err != nil {
		return nil, domainerror.Handle(ctx, err)
	}
	return tripproto.TripToProto(t), nil
}
