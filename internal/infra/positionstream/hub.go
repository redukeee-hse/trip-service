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

type subscriber struct {
	ch   chan trip.Position
	done chan struct{}
}

func (s *subscriber) close() {
	close(s.done)
	close(s.ch)
}

// Hub хранит открытые подписки по trip_id.
type Hub struct {
	bufSize int

	mu     sync.Mutex
	closed bool
	subs   map[uuid.UUID]map[*subscriber]struct{}
}

func NewHub(bufSize int) *Hub {
	if bufSize <= 0 {
		bufSize = DefaultBufferSize
	}
	return &Hub{
		bufSize: bufSize,
		subs:    make(map[uuid.UUID]map[*subscriber]struct{}),
	}
}

// Subscribe подписывает клиента на координаты поездки.
// Возвращает:
//   - канал координат (только на чтение),
//   - сигнал завершения done (закрывается при переполнении буфера, CloseTrip, Close или unsubscribe,
//     чтобы прервать даже заблокированный stream.Send),
//   - идемпотентную функцию отписки unsubscribe,
//   - ok=false, если Hub уже остановлен (Close).
func (h *Hub) Subscribe(tripID uuid.UUID) (<-chan trip.Position, <-chan struct{}, func(), bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return nil, nil, func() {}, false
	}

	sub := &subscriber{
		ch:   make(chan trip.Position, h.bufSize),
		done: make(chan struct{}),
	}
	if h.subs[tripID] == nil {
		h.subs[tripID] = make(map[*subscriber]struct{})
	}
	h.subs[tripID][sub] = struct{}{}

	unsubscribe := func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if subs, ok := h.subs[tripID]; ok {
			if _, exists := subs[sub]; exists {
				delete(subs, sub)
				if len(subs) == 0 {
					delete(h.subs, tripID)
				}
				sub.close()
			}
		}
	}

	return sub.ch, sub.done, unsubscribe, true
}

// Publish рассылает новую координату всем подписчикам pos.TripID.
func (h *Hub) Publish(pos trip.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()

	subs, ok := h.subs[pos.TripID]
	if !ok {
		return
	}

	for sub := range subs {
		select {
		case sub.ch <- pos:
		default:
			delete(subs, sub)
			sub.close()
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

	for sub := range subs {
		sub.close()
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
		for sub := range subs {
			sub.close()
		}
	}
	clear(h.subs)
}
