//go:build integration

package trip_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	"github.com/redukeee-hse/avitoService/internal/usecase/trip/addposition"
)

func lastPositionAt(t *testing.T, tripID uuid.UUID) *time.Time {
	t.Helper()
	var at *time.Time
	if err := testPool.QueryRow(context.Background(),
		`SELECT last_position_at FROM trips WHERE id = $1`, tripID).Scan(&at); err != nil {
		t.Fatalf("select last_position_at: %v", err)
	}
	return at
}

func TestAddPosition(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo, _ := setup(t)

	tr := newTrip(t, uuid.New())
	if err := repo.Create(ctx, tr); err != nil {
		t.Fatalf("create trip: %v", err)
	}

	at := time.Date(2026, 11, 27, 10, 5, 0, 123456000, time.UTC)
	in := trip.Position{TripID: tr.ID, Coordinates: trip.Coordinates{Latitude: 59.9343, Longitude: 30.3351}, RecordedAt: at}

	first, err := repo.AddPosition(ctx, in)
	if err != nil {
		t.Fatalf("AddPosition: %v", err)
	}
	second, err := repo.AddPosition(ctx, in)
	if err != nil {
		t.Fatalf("AddPosition: %v", err)
	}
	if first.ID == 0 || second.ID <= first.ID {
		t.Errorf("ids = %d, %d: want id из БД, растущие", first.ID, second.ID)
	}

	var lat, lon float64
	var got time.Time
	if err := testPool.QueryRow(ctx,
		`SELECT latitude, longitude, recorded_at FROM trip_positions WHERE id = $1`, first.ID).
		Scan(&lat, &lon, &got); err != nil {
		t.Fatalf("select position: %v", err)
	}
	if lat != 59.9343 || lon != 30.3351 || !got.Equal(at) {
		t.Errorf("в БД (%v, %v, %v), want (59.9343, 30.3351, %v)", lat, lon, got, at)
	}
}

// Главный тест задачи: last_position_at только растёт, а первая точка
// записывается в NULL (ловушка «NULL < x — это не true»).
func TestTouchLastPosition_OnlyMovesForward(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo, _ := setup(t)

	tr := newTrip(t, uuid.New())
	if err := repo.Create(ctx, tr); err != nil {
		t.Fatalf("create trip: %v", err)
	}
	if got := lastPositionAt(t, tr.ID); got != nil {
		t.Fatalf("у новой поездки last_position_at = %v, want NULL", got)
	}

	t1205 := time.Date(2026, 11, 27, 12, 5, 0, 0, time.UTC)
	t1201 := time.Date(2026, 11, 27, 12, 1, 0, 0, time.UTC)
	t1210 := time.Date(2026, 11, 27, 12, 10, 0, 0, time.UTC)

	steps := []struct {
		name string
		at   time.Time
		want time.Time
	}{
		{"первая точка: NULL → 12:05", t1205, t1205},
		{"опоздавшая 12:01 не откатывает назад", t1201, t1205},
		{"повтор 12:05 ничего не ломает", t1205, t1205},
		{"свежая 12:10 сдвигает вперёд", t1210, t1210},
	}
	for _, s := range steps {
		if err := repo.TouchLastPosition(ctx, tr.ID, s.at); err != nil {
			t.Fatalf("%s: TouchLastPosition: %v", s.name, err)
		}
		got := lastPositionAt(t, tr.ID)
		if got == nil || !got.Equal(s.want) {
			t.Fatalf("%s: last_position_at = %v, want %v", s.name, got, s.want)
		}
	}
}

func TestTouchLastPosition_UsesServerTimeForUpdatedAt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo, _ := setup(t)
	tr := newTrip(t, uuid.New())
	if err := repo.Create(ctx, tr); err != nil {
		t.Fatalf("create trip: %v", err)
	}

	var createdAt, before time.Time
	if err := testPool.QueryRow(ctx,
		`SELECT created_at, clock_timestamp() FROM trips WHERE id = $1`, tr.ID).
		Scan(&createdAt, &before); err != nil {
		t.Fatalf("read time before updating trip: %v", err)
	}
	recordedAt := createdAt.Add(-time.Hour)
	if err := repo.TouchLastPosition(ctx, tr.ID, recordedAt); err != nil {
		t.Fatalf("TouchLastPosition: %v", err)
	}

	var lastPosition, updatedAt, after time.Time
	if err := testPool.QueryRow(ctx,
		`SELECT last_position_at, updated_at, clock_timestamp() FROM trips WHERE id = $1`, tr.ID).
		Scan(&lastPosition, &updatedAt, &after); err != nil {
		t.Fatalf("read timestamps after updating trip: %v", err)
	}
	if !lastPosition.Equal(recordedAt) {
		t.Errorf("last_position_at = %v, want %v", lastPosition, recordedAt)
	}
	if updatedAt.Before(before) || updatedAt.After(after) {
		t.Errorf("updated_at = %v, want between server times %v and %v", updatedAt, before, after)
	}
}

type noopPositionSideEffects struct{}

func (noopPositionSideEffects) Cancel(uuid.UUID)              {}
func (noopPositionSideEffects) PositionSaved(context.Context) {}

func TestAddPosition_RollsBackWhenTripUpdateFails(t *testing.T) {
	ctx := context.Background()
	repo, tx := setup(t)
	tr := newTrip(t, uuid.New())
	if err := repo.Create(ctx, tr); err != nil {
		t.Fatalf("create trip: %v", err)
	}

	// Триггер проверяет наличие точки в той же транзакции перед ошибкой UPDATE.
	const rejectedUpdate = "reject trip update after position insert"
	if _, err := testPool.Exec(ctx, `
		CREATE FUNCTION reject_position_trip_update() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NOT EXISTS (SELECT 1 FROM trip_positions WHERE trip_id = NEW.id) THEN
				RAISE EXCEPTION 'position insert did not happen before the update';
			END IF;
			RAISE EXCEPTION '`+rejectedUpdate+`';
		END;
		$$`); err != nil {
		t.Fatalf("create trip update trigger function: %v", err)
	}
	t.Cleanup(func() {
		if _, err := testPool.Exec(ctx, `DROP FUNCTION reject_position_trip_update()`); err != nil {
			t.Errorf("drop trip update trigger function: %v", err)
		}
	})
	if _, err := testPool.Exec(ctx, fmt.Sprintf(`
		CREATE TRIGGER reject_position_trip_update
		BEFORE UPDATE OF last_position_at ON trips
		FOR EACH ROW WHEN (OLD.id = '%s'::uuid)
		EXECUTE FUNCTION reject_position_trip_update()`, tr.ID)); err != nil {
		t.Fatalf("create trip update trigger: %v", err)
	}
	t.Cleanup(func() {
		if _, err := testPool.Exec(ctx, `DROP TRIGGER reject_position_trip_update ON trips`); err != nil {
			t.Errorf("drop trip update trigger: %v", err)
		}
	})

	sideEffects := noopPositionSideEffects{}
	usecase := addposition.New(tx, repo, sideEffects, sideEffects, time.Now)
	_, err := usecase.Execute(ctx, tr.ID, tr.StartPoint, tr.StartedAt)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Message != rejectedUpdate {
		t.Fatalf("Execute: got %v, want trip update error after successful insert", err)
	}

	positions, err := repo.ListPositions(ctx, tr.ID)
	if err != nil {
		t.Fatalf("ListPositions after rollback: %v", err)
	}
	if len(positions) != 0 {
		t.Errorf("positions after rollback = %v, want no rows", positions)
	}
}

// Несуществующая поездка — не ошибка репозитория: 0 строк обновлено.
// Существование проверяет use case через GetByIDForUpdate.
func TestTouchLastPosition_UnknownTrip(t *testing.T) {
	t.Parallel()
	repo, _ := setup(t)

	if err := repo.TouchLastPosition(context.Background(), uuid.New(), time.Now().UTC()); err != nil {
		t.Errorf("err = %v, want nil", err)
	}
}

// Маршрут по recorded_at, при равенстве — по id. Точки вставлены не по
// порядку (как приходит офлайн-пачка): без ORDER BY Postgres вернул бы их
// в порядке вставки, и тест бы упал.
func TestListPositions_Order(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo, _ := setup(t)

	tr := newTrip(t, uuid.New())
	if err := repo.Create(ctx, tr); err != nil {
		t.Fatalf("create trip: %v", err)
	}

	t1201 := time.Date(2026, 11, 27, 12, 1, 0, 0, time.UTC)
	t1205 := time.Date(2026, 11, 27, 12, 5, 0, 0, time.UTC)
	add := func(at time.Time, lat float64) int64 {
		p, err := repo.AddPosition(ctx, trip.Position{TripID: tr.ID, Coordinates: trip.Coordinates{Latitude: lat}, RecordedAt: at})
		if err != nil {
			t.Fatalf("AddPosition: %v", err)
		}
		return p.ID
	}
	late := add(t1205, 1)
	tieA := add(t1201, 2)
	tieB := add(t1201, 3)

	got, err := repo.ListPositions(ctx, tr.ID)
	if err != nil {
		t.Fatalf("ListPositions: %v", err)
	}
	ids := make([]int64, 0, len(got))
	for _, p := range got {
		ids = append(ids, p.ID)
	}
	want := []int64{tieA, tieB, late}
	if len(ids) != len(want) || ids[0] != want[0] || ids[1] != want[1] || ids[2] != want[2] {
		t.Fatalf("ids = %v, want %v (recorded_at, затем id)", ids, want)
	}
	if got[0].TripID != tr.ID || got[0].Coordinates.Latitude != 2 || !got[0].RecordedAt.Equal(t1201) {
		t.Errorf("первая точка %+v: поля прочитаны неверно", got[0])
	}
}

// Поездка без точек — пустой срез, не nil и не ошибка.
func TestListPositions_Empty(t *testing.T) {
	t.Parallel()
	repo, _ := setup(t)

	got, err := repo.ListPositions(context.Background(), uuid.New())
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("got %v, err %v; want пустой срез без ошибки", got, err)
	}
}
