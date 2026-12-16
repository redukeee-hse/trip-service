//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package watchpositions

import (
	"context"

	"github.com/google/uuid"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
)

type tripGetter interface {
	Execute(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}

type positionSubscriber interface {
	Subscribe(tripID uuid.UUID) (<-chan trip.Position, <-chan struct{}, func(), bool)
}
