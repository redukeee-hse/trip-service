package watchpositions

import (
	"context"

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

	// Регистрируем подписку ДО проверки статуса поездки: если FinishTrip
	// закроет подписки параллельно с чтением из БД, наша подписка получит
	// сигнал done и не останется висеть на завершённой поездке.
	ch, done, unsubscribe, ok := h.sub.Subscribe(tripID)
	if !ok {
		return nil
	}
	defer unsubscribe()

	ctx := stream.Context()
	t, err := h.trips.Execute(ctx, tripID)
	if err != nil {
		return domainerror.Handle(ctx, err)
	}
	if t.Status != trip.StatusActive {
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case pos, open := <-ch:
			if !open {
				return nil
			}
			sent, err := sendWithCancel(ctx, done, stream, tripproto.PositionToProto(pos))
			if err != nil {
				return err
			}
			if !sent {
				return nil
			}
		}
	}
}

// sendWithCancel выполняет stream.Send с возможностью прервать ожидание по ctx.Done
// или сигналу done (переполнение буфера медленного клиента / FinishTrip / shutdown):
// возврат из Handle закрывает gRPC-стрим на сервере и освобождает зависший Send.
func sendWithCancel(
	ctx context.Context,
	done <-chan struct{},
	stream grpc.ServerStreamingServer[tripv1.Position],
	pos *tripv1.Position,
) (bool, error) {
	errCh := make(chan error, 1)
	go func() {
		errCh <- stream.Send(pos)
	}()
	select {
	case err := <-errCh:
		return true, err
	case <-ctx.Done():
		return false, nil
	case <-done:
		return false, nil
	}
}
