package positions_test

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	"github.com/redukeee-hse/avitoService/internal/worker/positions"
)

var t0 = time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)

// at — задача поездки, молчащей с t0 + d.
func at(d time.Duration) positions.Task {
	return positions.Task{Trip: trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New(), LastSeenAt: t0.Add(d)}}
}

// take забирает задачу со страховкой от зависания.
func take(t *testing.T, q *positions.Queue) positions.Task {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	tk, ok := q.Take(ctx)
	if !ok {
		t.Fatal("Take не отдал задачу")
	}
	return tk
}

// ТЗ п. 11: три поездки кладём вперемешку — забираются начиная с той, что
// молчит дольше всех, на каком бы тике она ни пришла.
func TestPriority_Order(t *testing.T) {
	t.Parallel()

	q := positions.NewQueue(10, 0, time.Now)
	mid, fresh, oldest := at(5*time.Minute), at(10*time.Minute), at(0)
	q.Enqueue(mid)
	q.Enqueue(fresh)
	q.Enqueue(oldest)

	got := []uuid.UUID{take(t, q).Trip.ID, take(t, q).Trip.ID, take(t, q).Trip.ID}
	want := []uuid.UUID{oldest.Trip.ID, mid.Trip.ID, fresh.Trip.ID}
	if !slices.Equal(got, want) {
		t.Errorf("порядок %v, want от самой давней: %v", got, want)
	}
}

// Равное время — порядок всё равно детерминирован (по id), куча не ломается.
func TestPriority_SameTime(t *testing.T) {
	t.Parallel()

	q := positions.NewQueue(10, 0, time.Now)
	for range 5 {
		q.Enqueue(at(0))
	}
	seen := map[uuid.UUID]bool{}
	for range 5 {
		id := take(t, q).Trip.ID
		if seen[id] {
			t.Fatalf("поездка %s выдана дважды", id)
		}
		seen[id] = true
	}
}

// ТЗ п. 11: при полной очереди более старая поездка занимает место самой
// свежей, а более свежая дропается сама.
func TestPriority_Eviction(t *testing.T) {
	t.Parallel()

	q := positions.NewQueue(2, 0, time.Now)
	a, b := at(0), at(10*time.Minute)
	q.Enqueue(a)
	q.Enqueue(b)

	older := at(-5 * time.Minute)
	res, evicted := q.Enqueue(older)
	if res != positions.Queued || evicted == nil || evicted.Trip.ID != b.Trip.ID {
		t.Fatalf("Enqueue(старее всех) = %q, evicted %v; want queued и вытеснена самая свежая %s", res, evicted, b.Trip.ID)
	}
	if q.Len() != 2 {
		t.Errorf("Len = %d, want 2: ёмкость не должна расти", q.Len())
	}

	fresher := at(time.Hour)
	if res, evicted := q.Enqueue(fresher); res != positions.Dropped || evicted != nil {
		t.Errorf("Enqueue(свежее всех) = %q, evicted %v; want dropped без вытеснения", res, evicted)
	}

	// Вытесненную можно поставить снова — она не застряла как duplicate.
	q2 := positions.NewQueue(1, 0, time.Now)
	if res, _ := q2.Enqueue(b); res != positions.Queued {
		t.Errorf("вытесненная в свободную очередь = %q, want queued", res)
	}
	if got := []uuid.UUID{take(t, q).Trip.ID, take(t, q).Trip.ID}; !slices.Equal(got, []uuid.UUID{older.Trip.ID, a.Trip.ID}) {
		t.Errorf("после вытеснения порядок %v, want [%s %s]", got, older.Trip.ID, a.Trip.ID)
	}
}

// Время равно самой свежей в полной очереди — не старше, значит дроп.
func TestPriority_EvictionTieDrops(t *testing.T) {
	t.Parallel()

	q := positions.NewQueue(1, 0, time.Now)
	q.Enqueue(at(0))
	if res, evicted := q.Enqueue(at(0)); res != positions.Dropped || evicted != nil {
		t.Errorf("равное время = %q, evicted %v; want dropped", res, evicted)
	}
}

// ТЗ п. 11: координата пришла — задача честно удалена из очереди.
func TestPriority_CancelRemoves(t *testing.T) {
	t.Parallel()

	q := positions.NewQueue(10, 0, time.Now)
	var cancelled int
	q.OnCancel(func() { cancelled++ })
	a, b := at(0), at(time.Minute)
	q.Enqueue(a)
	q.Enqueue(b)

	q.Cancel(a.Trip.ID)
	q.Cancel(a.Trip.ID)  // повторная отмена — не ошибка и не второй счёт
	q.Cancel(uuid.New()) // поездки нет в очереди — ничего
	if q.Len() != 1 || cancelled != 1 {
		t.Fatalf("Len=%d cancelled=%d, want 1 и 1", q.Len(), cancelled)
	}
	if got := take(t, q).Trip.ID; got != b.Trip.ID {
		t.Errorf("выдана %s, want %s: отменённая не должна выдаваться", got, b.Trip.ID)
	}
	if res, _ := q.Enqueue(a); res != positions.Queued {
		t.Errorf("отменённую снова = %q, want queued", res)
	}
}

// Воркер ждёт задачу без Sleep: Take блокируется и просыпается от Enqueue.
func TestPriority_TakeWaitsForEnqueue(t *testing.T) {
	t.Parallel()

	q := positions.NewQueue(10, 0, time.Now)
	got := make(chan positions.Task, 1)
	go func() {
		tk, _ := q.Take(context.Background())
		got <- tk
	}()

	select {
	case <-got:
		t.Fatal("Take вернулся из пустой очереди")
	default:
	}
	a := at(0)
	q.Enqueue(a)
	select {
	case tk := <-got:
		if tk.Trip.ID != a.Trip.ID {
			t.Errorf("выдана %s, want %s", tk.Trip.ID, a.Trip.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Take не проснулся после Enqueue")
	}
}

// Close будит всех ждущих: они выходят, горутин не остаётся (goleak).
// Отмена ctx тоже прерывает ожидание.
func TestPriority_CloseAndCancelWakeWaiters(t *testing.T) {
	t.Parallel()

	q := positions.NewQueue(10, 0, time.Now)
	var wg sync.WaitGroup
	results := make(chan bool, 5)
	for range 4 {
		wg.Go(func() {
			_, ok := q.Take(context.Background())
			results <- ok
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	wg.Go(func() {
		_, ok := q.Take(ctx)
		results <- ok
	})

	cancel()
	q.Close()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ждущие Take не проснулись после Close и отмены ctx")
	}
	close(results)
	for ok := range results {
		if ok {
			t.Error("Take из пустой закрытой очереди вернул ok")
		}
	}
}

// Задачи, положенные после старта, разбирают все воркеры параллельно: один
// сигнал не должен будить только одного воркера, пока остальные спят.
func TestPriority_AllWorkersWakeUp(t *testing.T) {
	t.Parallel()

	const workers = 3
	started := make(chan struct{}, workers)
	release := make(chan struct{})
	p := &fakePusher{fn: func(context.Context, uuid.UUID) error {
		started <- struct{}{}
		<-release
		return nil
	}}
	q := positions.NewQueue(10, 0, time.Now)
	wait := startPool(t, context.Background(), newPool(q, p, workers, newFakeMetrics()))

	for i := range workers {
		q.Enqueue(at(time.Duration(i) * time.Minute)) // воркеры уже ждут
	}
	for range workers {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("не все воркеры проснулись: задача ждёт, пока воркер свободен")
		}
	}
	close(release)
	q.Close()
	wait()
}

// Сканер учитывает вытесненную поездку как dropped и не останавливает обход:
// дропнута не новая, а более свежая.
func TestScanner_EvictionCountsDropped(t *testing.T) {
	t.Parallel()

	q := positions.NewQueue(2, 0, time.Now)
	q.Enqueue(at(time.Hour))
	q.Enqueue(at(2 * time.Hour))

	older := []trip.StaleTrip{at(0).Trip, at(time.Minute).Trip}
	lister := &fakeLister{replies: []listReply{{trips: older}}}
	tk := &fakeTicker{c: make(chan time.Time)}
	m := &fakeScanMetrics{}
	s := positions.NewScanner(lister, q,
		positions.ScannerConfig{Interval: time.Second, StaleAfter: time.Second, BatchSize: 100},
		func(time.Duration) positions.Ticker { return tk },
		time.Now, noopTracer(), m, slog.New(slog.DiscardHandler))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.Run(ctx) }()
	tk.tick(t)
	cancel()
	<-done

	if m.get(positions.Queued) != 2 || m.get(positions.Dropped) != 2 {
		t.Errorf("queued=%d dropped=%d, want 2 и 2 (обе старые встали, обе свежие вытеснены)",
			m.get(positions.Queued), m.get(positions.Dropped))
	}
	if got := take(t, q).Trip.ID; got != older[0].ID {
		t.Errorf("первой выдана %s, want самую давнюю %s", got, older[0].ID)
	}
}
