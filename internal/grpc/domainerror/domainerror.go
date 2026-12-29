// Package domainerror — единое место перевода доменных ошибок в gRPC-статусы
// по таблице п. 4.1 ТЗ ЛР4.
package domainerror

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	"github.com/redukeee-hse/avitoService/internal/grpc/interceptor"
	"github.com/redukeee-hse/avitoService/internal/usecase/trip/create"
)

func Error(err error) error {
	var vErr *trip.ValidationError

	switch {
	case errors.As(err, &vErr):
		return status.Error(codes.InvalidArgument, vErr.Error())
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, "Trip not found")
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "Trip completed")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "Driver busy")
	case errors.Is(err, create.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, "Idempotency conflict")
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}

// Handle переводит ошибку в gRPC-статус, а для Internal дополнительно
// записывает исходную ошибку в спан и передаёт её в Logging-интерцептор.
func Handle(ctx context.Context, err error) error {
	stErr := Error(err)
	if status.Code(stErr) == codes.Internal {
		interceptor.ReportError(ctx, err)
		span := trace.SpanFromContext(ctx)
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, "internal_error")
		span.SetAttributes(attribute.String("error.type", "internal_error"))
	}
	return stErr
}

// InvalidArgument возвращает INVALID_ARGUMENT для ошибок формата запроса
// (битый UUID, отсутствующие обязательные поля proto).
func InvalidArgument(detail string) error {
	return status.Error(codes.InvalidArgument, detail)
}
