// Package positionstream — потокобезопасный in-memory pub/sub для рассылки
// новых координат подписчикам WatchTripPositions.
package positionstream

import (
	"sync"

	"github.com/google/uuid"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
)

// DefaultBufferSize — размер буфера одного подписчика; при переполнении
// медленный клиент отключается, не тормозя остальных и не копя память.
const DefaultBufferSize = 16

// Hub хранит открытые каналы подписчиков по trip_id.
type Hub struct {
	bufSize int

	mu     sync.Mutex
	closed bool
	subs   map[uuid.UUID]map[chan trip.Position]struct{}
}

func NewHub(bufSize int) *Hub {
	if bufSize <= 0 {
		bufSize = DefaultBufferSize
	}
	return &Hub{
		bufSize: bufSize,
		subs:    make(map[uuid.UUID]map[chan trip.Position]struct{}),
	}
}

// Subscribe подписывает клиента на координаты поездки.
// Возвращает канал (только на чтение), идемпотентную функцию отписки unsubscribe
// и ok=false, если Hub уже остановлен (Close).
func (h *Hub) Subscribe(tripID uuid.UUID) (<-chan trip.Position, func(), bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return nil, func() {}, false
	}

	ch := make(chan trip.Position, h.bufSize)
	if h.subs[tripID] == nil {
		h.subs[tripID] = make(map[chan trip.Position]struct{})
	}
	h.subs[tripID][ch] = struct{}{}

	unsubscribe := func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if _, ok := h.subs[tripID][ch]; ok {
			delete(h.subs[tripID], ch)
			if len(h.subs[tripID]) == 0 {
				delete(h.subs, tripID)
			}
			close(ch)
		}
	}

	return ch, unsubscribe, true
}

// Publish рассылает новую координату всем подписчикам pos.TripID.
func (h *Hub) Publish(pos trip.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()

	subs, ok := h.subs[pos.TripID]
	if !ok {
		return
	}

	for ch := range subs {
		select {
		case ch <- pos:
		default:
			delete(subs, ch)
			close(ch)
		}
	}
	if len(subs) == 0 {
		delete(h.subs, pos.TripID)
	}
}

// CloseTrip закрывает потоки всех подписчиков завершённой поездки.
func (h *Hub) CloseTrip(tripID uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()

	subs, ok := h.subs[tripID]
	if !ok {
		return
	}
	delete(h.subs, tripID)

	for ch := range subs {
		close(ch)
	}
}

// Close останавливает Hub при graceful shutdown сервиса: закрывает все
// открытые потоки и запрещает новые подписки.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return
	}
	h.closed = true

	for _, subs := range h.subs {
		for ch := range subs {
			close(ch)
		}
	}
	clear(h.subs)
}
