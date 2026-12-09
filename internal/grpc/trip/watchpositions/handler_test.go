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

	mu   sync.Mutex
	sent []*tripv1.Position
	onTx func()
}

func (f *fakeStream) Context() context.Context { return f.ctx }

func (f *fakeStream) Send(pos *tripv1.Position) error {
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
	tripID := uuid.New()

	trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{}, trip.ErrTripNotFound)

	h := watchpositions.New(trips, NewMockpositionSubscriber(ctrl))
	err := h.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, &fakeStream{ctx: context.Background()})
	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestHandle_AlreadyCompletedTripClosesImmediately(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	tripID := uuid.New()

	trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
		ID:     tripID,
		Status: trip.StatusCompleted,
	}, nil)

	h := watchpositions.New(trips, NewMockpositionSubscriber(ctrl))
	stream := &fakeStream{ctx: context.Background()}

	err := h.Handle(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, stream)
	require.NoError(t, err)
	require.Empty(t, stream.snapshot())
}

func TestHandle_HubClosedReturnsNil(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)
	tripID := uuid.New()

	trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
		ID:     tripID,
		Status: trip.StatusActive,
	}, nil)
	sub.EXPECT().Subscribe(tripID).Return(nil, nil, false)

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
	unsubscribed := false

	trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
		ID:     tripID,
		Status: trip.StatusActive,
	}, nil)
	sub.EXPECT().Subscribe(tripID).Return(ch, func() { unsubscribed = true }, true)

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

	// Завершаем поездку — канал закрывается, поток корректно завершается.
	close(ch)

	require.NoError(t, <-done)
	require.True(t, unsubscribed)
	got := stream.snapshot()
	require.Len(t, got, 2)
	require.Equal(t, int64(1), got[0].GetId())
	require.Equal(t, int64(2), got[1].GetId())
}

func TestHandle_ClientCancelStopsStream(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	trips := NewMocktripGetter(ctrl)
	sub := NewMockpositionSubscriber(ctrl)
	tripID := uuid.New()

	ch := make(chan trip.Position, 1)
	unsubscribed := make(chan struct{})

	trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
		ID:     tripID,
		Status: trip.StatusActive,
	}, nil)
	sub.EXPECT().Subscribe(tripID).Return(ch, func() { close(unsubscribed) }, true)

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
	ch <- trip.Position{ID: 7, TripID: tripID}

	trips.EXPECT().Execute(gomock.Any(), tripID).Return(trip.Trip{
		ID:     tripID,
		Status: trip.StatusActive,
	}, nil)
	sub.EXPECT().Subscribe(tripID).Return(ch, func() {}, true)

	wantErr := errors.New("broken pipe")
	h := watchpositions.New(trips, sub)
	err := h.Handle(
		&tripv1.WatchTripPositionsRequest{TripId: tripID.String()},
		&fakeStream{ctx: context.Background(), sendErr: wantErr},
	)
	require.ErrorIs(t, err, wantErr)
}
