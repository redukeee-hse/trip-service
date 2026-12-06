// Package positions — опрос устаревших поездок: сканер, очередь и пул воркеров.
package positions

import (
	"bytes"
	"container/heap"
	"context"
	"maps"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
)

// Task — задача воркеру: опросить водителя поездки.
type Task struct {
	Trip   trip.StaleTrip
	Origin trace.SpanContext // спан обхода сканера, для span link
}

// EnqueueResult — значения лейбла result метрики tripgo.stale_checks.
type EnqueueResult string

const (
	Queued    EnqueueResult = "queued"
	Duplicate EnqueueResult = "duplicate" // в очереди, в обработке или слишком рано для повтора
	Dropped   EnqueueResult = "dropped"   // очередь полна или закрыта
)

// Queue — ограниченная приоритетная очередь: первой отдаётся поездка, которая
// молчит дольше всех. Всё состояние — под mu: его меняют сканер, воркеры и
// ручка координат.
type Queue struct {
	capacity int
	cooldown time.Duration
	now      func() time.Time

	mu          sync.Mutex
	items       taskHeap                // задачи по приоритету
	queued      map[uuid.UUID]*heapItem // поездка → её элемент в куче
	busy        map[uuid.UUID]struct{}  // поездки, которые сейчас обрабатывает воркер
	nextRequest map[uuid.UUID]time.Time
	nextCleanup time.Time
	closed      bool
	onCancel    func()

	ready    chan struct{} // «в очереди что-то появилось»; буфер 1
	closedCh chan struct{} // закрывается в Close и будит всех ждущих
}

func NewQueue(size int, cooldown time.Duration, now func() time.Time) *Queue {
	return &Queue{
		capacity:    size,
		cooldown:    cooldown,
		now:         now,
		items:       make(taskHeap, 0, size),
		queued:      make(map[uuid.UUID]*heapItem, size),
		busy:        make(map[uuid.UUID]struct{}),
		nextRequest: make(map[uuid.UUID]time.Time),
		onCancel:    func() {},
		ready:       make(chan struct{}, 1),
		closedCh:    make(chan struct{}),
	}
}

// OnCancel задаёт, что делать при отмене задачи координатой (метрика
// cancelled). Вызывать до запуска.
func (q *Queue) OnCancel(fn func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.onCancel = fn
}

// Enqueue не блокируется. При полной очереди новая поездка вытесняет самую
// свежую, если молчит дольше неё; вытесненная возвращается в evicted.
// Иначе дропается сама новая.
func (q *Queue) Enqueue(t Task) (res EnqueueResult, evicted *Task) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return Dropped, nil
	}
	now := q.now()
	if !now.Before(q.nextCleanup) {
		maps.DeleteFunc(q.nextRequest, func(_ uuid.UUID, next time.Time) bool { return !now.Before(next) })
		q.nextCleanup = now.Add(q.cooldown)
	}
	if now.Before(q.nextRequest[t.Trip.ID]) {
		return Duplicate, nil
	}
	if _, ok := q.queued[t.Trip.ID]; ok {
		return Duplicate, nil
	}
	if _, ok := q.busy[t.Trip.ID]; ok {
		return Duplicate, nil
	}

	if q.items.Len() >= q.capacity {
		newest := q.items.newest()
		if !t.Trip.LastSeenAt.Before(newest.task.Trip.LastSeenAt) {
			return Dropped, nil
		}
		heap.Remove(&q.items, newest.index)
		delete(q.queued, newest.task.Trip.ID)
		evicted = &newest.task
	}

	item := &heapItem{task: t}
	heap.Push(&q.items, item)
	q.queued[t.Trip.ID] = item
	q.signal()
	return Queued, evicted
}

// Take отдаёт самую давно молчащую задачу, а если очередь пуста — ждёт.
// ok == false: отменён ctx или очередь закрыта и опустела.
func (q *Queue) Take(ctx context.Context) (t Task, ok bool) {
	for {
		q.mu.Lock()
		if ctx.Err() != nil {
			q.mu.Unlock()
			return Task{}, false
		}
		if q.items.Len() > 0 {
			item, _ := heap.Pop(&q.items).(*heapItem)
			delete(q.queued, item.task.Trip.ID)
			q.busy[item.task.Trip.ID] = struct{}{}
			if q.items.Len() > 0 {
				q.signal() // осталось ещё — разбудить следующего воркера
			}
			q.mu.Unlock()
			return item.task, true
		}
		closed := q.closed
		q.mu.Unlock()

		if closed {
			return Task{}, false
		}

		select {
		case <-ctx.Done():
			return Task{}, false
		case <-q.ready:
		case <-q.closedCh:
		}
	}
}

// Cancel отменяет опрос поездки: пришла координата. Задача честно
// удаляется из очереди; уже взятую воркером не прерываем.
func (q *Queue) Cancel(tripID uuid.UUID) {
	q.mu.Lock()
	defer q.mu.Unlock()
	item, ok := q.queued[tripID]
	if !ok {
		return
	}
	heap.Remove(&q.items, item.index)
	delete(q.queued, tripID)
	q.onCancel()
}

// Close запрещает новые задачи и будит ждущих воркеров: они дорабатывают
// очередь и выходят. Вызывать после остановки сканера.
func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	close(q.closedCh)
}

// Len — сколько задач ждёт в очереди, для gauge queue.size.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.items.Len()
}

// done снимает отметку обработки и сохраняет паузу с момента вызова Push Service.
func (q *Queue) done(tripID uuid.UUID, sentAt time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.busy, tripID)
	if !sentAt.IsZero() && q.cooldown > 0 {
		q.nextRequest[tripID] = sentAt.Add(q.cooldown)
	}
}

// signal будит одного ждущего воркера. Не блокируется: если сигнал уже
// лежит в буфере, второй не нужен. Вызывать под mu.
func (q *Queue) signal() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// heapItem — элемент кучи; index нужен heap.Remove при отмене и вытеснении.
type heapItem struct {
	task  Task
	index int
}

// taskHeap реализует heap.Interface: min-куча по времени последней
// известной активности поездки.
type taskHeap []*heapItem

func (h taskHeap) Len() int { return len(h) }

func (h taskHeap) Less(i, j int) bool {
	a, b := &h[i].task.Trip, &h[j].task.Trip
	if order := a.LastSeenAt.Compare(b.LastSeenAt); order != 0 {
		return order < 0
	}
	return bytes.Compare(a.ID[:], b.ID[:]) < 0
}

// newest — самая свежая задача. Куча упорядочена по минимуму, поэтому
// максимум ищем простым проходом: ёмкость небольшая.
func (h taskHeap) newest() *heapItem {
	newest := h[0]
	for _, item := range h[1:] {
		if item.task.Trip.LastSeenAt.After(newest.task.Trip.LastSeenAt) {
			newest = item
		}
	}
	return newest
}

func (h taskHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *taskHeap) Push(x any) {
	item, _ := x.(*heapItem)
	item.index = len(*h)
	*h = append(*h, item)
}

func (h *taskHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // не держим ссылку — сборщик мусора освободит задачу
	item.index = -1
	*h = old[:n-1]
	return item
}
