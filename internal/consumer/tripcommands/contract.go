//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripcommands

import (
	"context"

	"github.com/google/uuid"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	"github.com/redukeee-hse/avitoService/internal/infra/kafka"
)

type txManager interface {
	Do(ctx context.Context, fn func(ctx context.Context) error) error
}

type commandRepository interface {
	CommandProcessed(ctx context.Context, commandID uuid.UUID) (bool, error)
	RecordCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error)
}

type tripCreator interface {
	Execute(ctx context.Context, in trip.Trip, idempotencyKey *uuid.UUID) (trip.Trip, bool, error)
}

type dlqPublisher interface {
	PublishDLQ(ctx context.Context, dlqTopic string, orig kafka.DLQRecord, reason string, cause error) error
}

type commandMetrics interface {
	CommandConsumed(ctx context.Context, result string)
}
