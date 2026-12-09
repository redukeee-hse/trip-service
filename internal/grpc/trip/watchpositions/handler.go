package watchpositions

import (
	"github.com/google/uuid"
	"google.golang.org/grpc"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/domainerror"
	"github.com/redukeee-hse/avitoService/internal/grpc/tripproto"
)

type Handler struct {
	trips tripGetter
	sub   positionSubscriber
}

func New(trips tripGetter, sub positionSubscriber) *Handler {
	return &Handler{trips: trips, sub: sub}
}

// Handle стримит новые координаты поездки, пока поездка активна, клиент не
// отключился и сервис не останавливается.
func (h *Handler) Handle(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	if req == nil {
		return domainerror.InvalidArgument("request is nil")
	}

	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return domainerror.InvalidArgument("invalid trip_id")
	}
	ctx := stream.Context()
	t, err := h.trips.Execute(ctx, tripID)
	if err != nil {
		return domainerror.Handle(ctx, err)
	}
	if t.Status != trip.StatusActive {
		return nil
	}

	ch, unsubscribe, ok := h.sub.Subscribe(tripID)
	if !ok {
		return nil
	}
	defer unsubscribe()
	for {
		select {
		case <-ctx.Done():
			return nil
		case pos, open := <-ch:
			if !open {
				return nil
			}
			if err := stream.Send(tripproto.PositionToProto(pos)); err != nil {
				return err
			}
		}
	}
}
