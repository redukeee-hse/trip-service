package positionstream_test

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	"github.com/redukeee-hse/avitoService/internal/infra/positionstream"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func samplePos(tripID uuid.UUID, id int64) trip.Position {
	return trip.Position{
		ID:          id,
		TripID:      tripID,
		Coordinates: trip.Coordinates{Latitude: 55.7558, Longitude: 37.6173},
		RecordedAt:  time.Now().UTC(),
	}
}

func TestHub_MultipleSubscribersReceivePositions(t *testing.T) {
	t.Parallel()

	hub := positionstream.NewHub(0) // проверка дефолтного буфера
	defer hub.Close()

	tripID := uuid.New()
	otherTripID := uuid.New()

	ch1, unsub1, ok := hub.Subscribe(tripID)
	require.True(t, ok)
	defer unsub1()

	ch2, unsub2, ok := hub.Subscribe(tripID)
	require.True(t, ok)
	defer unsub2()

	otherCh, unsubOther, ok := hub.Subscribe(otherTripID)
	require.True(t, ok)
	defer unsubOther()

	pos := samplePos(tripID, 1)
	hub.Publish(pos)

	got1 := <-ch1
	got2 := <-ch2
	require.Equal(t, pos.ID, got1.ID)
	require.Equal(t, pos.ID, got2.ID)

	select {
	case p := <-otherCh:
		t.Fatalf("unexpected position on other trip: %+v", p)
	default:
	}
}

func TestHub_SlowSubscriberDisconnectedWithoutBlockingFast(t *testing.T) {
	t.Parallel()

	hub := positionstream.NewHub(2)
	defer hub.Close()

	tripID := uuid.New()

	slowCh, unsubSlow, ok := hub.Subscribe(tripID)
	require.True(t, ok)
	defer unsubSlow()

	fastCh, unsubFast, ok := hub.Subscribe(tripID)
	require.True(t, ok)
	defer unsubFast()

	// Заполняем буфер slowCh (2 элемента), fastCh успевает вычитывать.
	hub.Publish(samplePos(tripID, 1))
	require.Equal(t, int64(1), (<-fastCh).ID)

	hub.Publish(samplePos(tripID, 2))
	require.Equal(t, int64(2), (<-fastCh).ID)

	// 3-я публикация переполняет slowCh -> slowCh закрывается, fastCh получает позицию.
	hub.Publish(samplePos(tripID, 3))
	require.Equal(t, int64(3), (<-fastCh).ID)

	// Вычитываем 2 буферизованные позиции из slowCh, затем канал должен быть закрыт.
	require.Equal(t, int64(1), (<-slowCh).ID)
	require.Equal(t, int64(2), (<-slowCh).ID)
	_, open := <-slowCh
	require.False(t, open)

	// Повторный unsubSlow не должен паниковать (double close).
	require.NotPanics(t, unsubSlow)
}

func TestHub_CloseTripClosesOnlyThatTrip(t *testing.T) {
	t.Parallel()

	hub := positionstream.NewHub(4)
	defer hub.Close()

	tripA := uuid.New()
	tripB := uuid.New()

	chA, unsubA, ok := hub.Subscribe(tripA)
	require.True(t, ok)
	defer unsubA()

	chB, unsubB, ok := hub.Subscribe(tripB)
	require.True(t, ok)
	defer unsubB()

	hub.CloseTrip(tripA)

	_, open := <-chA
	require.False(t, open)

	// Повторный unsubA и повторный CloseTrip безопасны.
	require.NotPanics(t, unsubA)
	require.NotPanics(t, func() { hub.CloseTrip(tripA) })

	// tripB продолжает работать.
	hub.Publish(samplePos(tripB, 42))
	require.Equal(t, int64(42), (<-chB).ID)
}

func TestHub_CloseStopsAllAndRejectsNewSubscriptions(t *testing.T) {
	t.Parallel()

	hub := positionstream.NewHub(4)
	tripID := uuid.New()

	ch, unsub, ok := hub.Subscribe(tripID)
	require.True(t, ok)

	hub.Close()

	_, open := <-ch
	require.False(t, open)

	// Идемпотентность unsub и Close.
	require.NotPanics(t, unsub)
	require.NotPanics(t, hub.Close)

	// Новые подписки после Close отклоняются.
	ch2, unsub2, ok := hub.Subscribe(tripID)
	require.False(t, ok)
	require.Nil(t, ch2)
	require.NotPanics(t, unsub2)

	// Publish после Close не паникует.
	require.NotPanics(t, func() { hub.Publish(samplePos(tripID, 1)) })
}

func TestHub_ConcurrentPublishSubscribeUnsubscribe(t *testing.T) {
	t.Parallel()

	hub := positionstream.NewHub(8)
	tripID := uuid.New()

	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			ch, unsub, ok := hub.Subscribe(tripID)
			if !ok {
				return
			}
			defer unsub()

			for range 20 {
				hub.Publish(samplePos(tripID, int64(n)))
				select {
				case _, open := <-ch:
					if !open {
						return
					}
				default:
				}
			}
		}(i)
	}

	wg.Wait()
	hub.Close()
}
