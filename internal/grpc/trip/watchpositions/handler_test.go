package watchpositions_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/watchpositions"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type fakeStream struct {
	grpc.ServerStream
	ctx     context.Context
	sendErr error

	mu      sync.Mutex
	sent    []*tripv1.Position
	onTx    func()
	blockOn chan struct{}
	entered chan struct{}
}

func (f *fakeStream) Context() context.Context { return f.ctx }

func (f *fakeStream) Send(pos *tripv1.Position) error {
	if f.entered != nil {
		close(f.entered)
	}
	if f.blockOn != nil {
		<-f.blockOn
		return errors.New("stream closed by server")
	}
	if f.sendErr != nil {
		return f.sendErr
	}
	f.mu.Lock()
	f.sent = append(f.sent, pos)
	f.mu.Unlock()
	if f.onTx != nil {
		f.onTx()
	}
	return nil
}

func (f *fakeStream) snapshot() []*tripv1.Position {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*tripv1.Position, len(f.sent))
	copy(out, f.sent)
	return out
}

func TestHandle_NilRequest(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	h := watchpositions.New(NewMocktripGetter(ctrl), NewMockpositionSubscriber(ctrl))

	err := h.Handle(nil, &fakeStream{ctx: context.Background()})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestHandle_InvalidTripID(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	h := watchpositions.New(NewMocktripGetter(ctrl), NewMockpositionSubscriber(ctrl))

	err := h.Handle(&tripv1.WatchTripPositionsRequest{TripId: "not-a-uuid"}, &fakeStream{ctx: context.Background()})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestHandle_TripNotFound(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)
	tripID := uuid.New()

	ch := make(chan trip.Position, 1)
	done := make(chan struct{})
	unsubscribed := false

	gomock.InOrder(
		sub.EXPECT().Subscribe(tripID).Return(ch, done, func() { unsubscribed = true }, true),
		trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{}, trip.ErrTripNotFound),
	)

	h := watchpositions.New(trips, sub)
	err := h.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, &fakeStream{ctx: context.Background()})
	require.Equal(t, codes.NotFound, status.Code(err))
	require.True(t, unsubscribed)
}

func TestHandle_AlreadyCompletedTripClosesImmediately(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)
	tripID := uuid.New()

	ch := make(chan trip.Position, 1)
	done := make(chan struct{})
	unsubscribed := false

	gomock.InOrder(
		sub.EXPECT().Subscribe(tripID).Return(ch, done, func() { unsubscribed = true }, true),
		trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
			ID:     tripID,
			Status: trip.StatusCompleted,
		}, nil),
	)

	h := watchpositions.New(trips, sub)
	stream := &fakeStream{ctx: context.Background()}

	err := h.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, stream)
	require.NoError(t, err)
	require.True(t, unsubscribed)
	require.Empty(t, stream.snapshot())
}

// Проверяем гонку: FinishTrip закрыл подписки после Subscribe, но пока Execute
// ещё читал старый статус active — Handle должен сразу завершиться, а не зависнуть.
func TestHandle_FinishRacingWithStatusReadDoesNotHang(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)
	tripID := uuid.New()

	ch := make(chan trip.Position, 1)
	done := make(chan struct{})

	gomock.InOrder(
		sub.EXPECT().Subscribe(tripID).Return(ch, done, func() {}, true),
		trips.EXPECT().Execute(gomock.Any(), tripID).DoAndReturn(func(_ context.Context, _ uuid.UUID) (trip.Trip, error) {
			// Имитируем FinishTrip -> CloseTrip во время чтения статуса.
			close(done)
			close(ch)
			return trip.Trip{ID: tripID, Status: trip.StatusActive}, nil
		}),
	)

	h := watchpositions.New(trips, sub)
	err := h.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, &fakeStream{ctx: context.Background()})
	require.NoError(t, err)
}

func TestHandle_HubClosedReturnsNil(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)
	tripID := uuid.New()

	sub.EXPECT().Subscribe(tripID).Return(nil, nil, nil, false)

	h := watchpositions.New(trips, sub)
	err := h.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, &fakeStream{ctx: context.Background()})
	require.NoError(t, err)
}

func TestHandle_StreamsPositionsUntilFinish(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)

	tripID := uuid.New()
	ch := make(chan trip.Position, 2)
	doneCh := make(chan struct{})
	unsubscribed := false

	gomock.InOrder(
		sub.EXPECT().Subscribe(tripID).Return(ch, doneCh, func() { unsubscribed = true }, true),
		trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
			ID:     tripID,
			Status: trip.StatusActive,
		}, nil),
	)

	h := watchpositions.New(trips, sub)

	sentCh := make(chan struct{}, 2)
	stream := &fakeStream{
		ctx:  context.Background(),
		onTx: func() { sentCh <- struct{}{} },
	}

	done := make(chan error, 1)
	go func() {
		done <- h.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, stream)
	}()

	ch <- trip.Position{
		ID:          1,
		TripID:      tripID,
		Coordinates: trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
		RecordedAt:  time.Now().UTC(),
	}
	<-sentCh

	ch <- trip.Position{
		ID:          2,
		TripID:      tripID,
		Coordinates: trip.Coordinates{Latitude: 55.76, Longitude: 37.62},
		RecordedAt:  time.Now().UTC(),
	}
	<-sentCh

	close(doneCh)
	close(ch)

	require.NoError(t, <-done)
	require.True(t, unsubscribed)
	got := stream.snapshot()
	require.Len(t, got, 2)
	require.Equal(t, int64(1), got[0].GetId())
	require.Equal(t, int64(2), got[1].GetId())
}

// Проверяем, что при реально заблокированном stream.Send (переполненное транспортное
// окно медленного клиента) сигнал done от переполнения буфера прерывает ожидание
// и завершает Handle, чтобы gRPC-сервер закрыл стрим и освободил Send.
func TestHandle_OverflowUnblocksBlockedSend(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)
	tripID := uuid.New()

	ch := make(chan trip.Position, 2)
	doneCh := make(chan struct{})
	unsubscribed := make(chan struct{})

	gomock.InOrder(
		sub.EXPECT().Subscribe(tripID).Return(ch, doneCh, func() { close(unsubscribed) }, true),
		trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
			ID:     tripID,
			Status: trip.StatusActive,
		}, nil),
	)

	sendEntered := make(chan struct{})
	streamClosed := make(chan struct{})
	stream := &fakeStream{
		ctx:     context.Background(),
		entered: sendEntered,
		blockOn: streamClosed,
	}

	h := watchpositions.New(trips, sub)
	handleDone := make(chan error, 1)
	go func() {
		handleDone <- h.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, stream)
	}()

	// Первая позиция попадает в stream.Send и наглухо блокируется.
	ch <- trip.Position{ID: 1, TripID: tripID}
	<-sendEntered

	// Буфер переполняется: в ch лежат непрочитанные элементы, но Hub закрывает doneCh и ch.
	ch <- trip.Position{ID: 2, TripID: tripID}
	ch <- trip.Position{ID: 3, TripID: tripID}
	close(doneCh)
	close(ch)

	// Handle должен вернуться сразу, не дожидаясь разблокировки Send.
	select {
	case err := <-handleDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Handle stayed blocked in stream.Send after overflow signal")
	}
	<-unsubscribed

	// Возврат из Handle закрывает серверный стрим в gRPC и освобождает горутину Send.
	close(streamClosed)
}

func TestHandle_ClientCancelStopsStream(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)
	tripID := uuid.New()

	ch := make(chan trip.Position, 1)
	doneCh := make(chan struct{})
	unsubscribed := make(chan struct{})

	gomock.InOrder(
		sub.EXPECT().Subscribe(tripID).Return(ch, doneCh, func() { close(unsubscribed) }, true),
		trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
			ID:     tripID,
			Status: trip.StatusActive,
		}, nil),
	)

	ctx, cancel := context.WithCancel(context.Background())
	h := watchpositions.New(trips, sub)

	done := make(chan error, 1)
	go func() {
		done <- h.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, &fakeStream{ctx: ctx})
	}()

	cancel()
	require.NoError(t, <-done)
	<-unsubscribed
}

func TestHandle_SendErrorPropagated(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)
	tripID := uuid.New()

	ch := make(chan trip.Position, 1)
	doneCh := make(chan struct{})
	ch <- trip.Position{ID: 7, TripID: tripID}

	gomock.InOrder(
		sub.EXPECT().Subscribe(tripID).Return(ch, doneCh, func() {}, true),
		trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
			ID:     tripID,
			Status: trip.StatusActive,
		}, nil),
	)

	wantErr := errors.New("broken pipe")
	h := watchpositions.New(trips, sub)
	err := h.Handle(
		&tripv1.WatchTripPositionsRequest{TripId: tripID.String()},
		&fakeStream{ctx: context.Background(), sendErr: wantErr},
	)
	require.ErrorIs(t, err, wantErr)
}
