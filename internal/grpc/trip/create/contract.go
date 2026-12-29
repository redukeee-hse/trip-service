//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package create

import (
	"context"

	"github.com/google/uuid"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
)

type tripCreator interface {
	Execute(ctx context.Context, in trip.Trip, idempotencyKey *uuid.UUID) (trip.Trip, bool, error)
}
