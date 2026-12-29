// Package interceptor содержит gRPC unary interceptor'ы: Recover, Logging и Metrics.
package interceptor

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Recover ловит панику в gRPC-хендлере, логирует её со стектрейсом, помечает
// спан ошибкой и возвращает клиенту codes.Internal без деталей.
func Recover(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if p := recover(); p != nil {
				span := trace.SpanFromContext(ctx)
				span.SetStatus(otelcodes.Error, "panic")
				span.SetAttributes(attribute.String("error.type", "panic"))

				log.LogAttrs(ctx, slog.LevelError, "grpc panic recovered",
					slog.String("method", info.FullMethod),
					slog.String("panic", fmt.Sprint(p)),
					slog.String("stack", string(debug.Stack())),
				)
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return handler(ctx, req)
	}
}
