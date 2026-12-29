//go:build integration

package trip_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	"github.com/redukeee-hse/avitoService/internal/infra/postgres/transaction"
	triprepo "github.com/redukeee-hse/avitoService/internal/repository/trip"
)

func TestRepository_CommandInbox(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	tx := transaction.New(testPool)
	repo := triprepo.New(tx, 3*time.Second)

	tripID := uuid.New()
	cmdID := uuid.New()
	t.Cleanup(func() {
		_, _ = testPool.Exec(context.Background(), "DELETE FROM trips WHERE id = $1", tripID)
	})

	tr, err := trip.New(
		tripID,
		uuid.New(),
		uuid.New(),
		trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
		trip.Coordinates{Latitude: 59.92, Longitude: 30.36},
		1450,
		time.Now().UTC().Truncate(time.Microsecond),
	)
	if err != nil {
		t.Fatalf("trip.New: %v", err)
	}
	if err := repo.Create(ctx, tr); err != nil {
		t.Fatalf("Create: %v", err)
	}

	processed, err := repo.CommandProcessed(ctx, cmdID)
	if err != nil {
		t.Fatalf("CommandProcessed before: %v", err)
	}
	if processed {
		t.Fatal("expected CommandProcessed=false before insert")
	}

	inserted, err := repo.RecordCommand(ctx, cmdID, tripID)
	if err != nil {
		t.Fatalf("RecordCommand first: %v", err)
	}
	if !inserted {
		t.Fatal("expected first RecordCommand to insert")
	}

	processed, err = repo.CommandProcessed(ctx, cmdID)
	if err != nil {
		t.Fatalf("CommandProcessed after: %v", err)
	}
	if !processed {
		t.Fatal("expected CommandProcessed=true after insert")
	}

	insertedAgain, err := repo.RecordCommand(ctx, cmdID, tripID)
	if err != nil {
		t.Fatalf("RecordCommand second: %v", err)
	}
	if insertedAgain {
		t.Fatal("expected duplicate RecordCommand to return false (ON CONFLICT DO NOTHING)")
	}
}
