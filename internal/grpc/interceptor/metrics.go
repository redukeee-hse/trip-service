package interceptor

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

const meterName = "github.com/redukeee-hse/avitoService/internal/grpc/interceptor"

var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Metrics пишет гистограмму rpc.server.duration (секунды) с лейблами
// rpc.method и rpc.grpc.status_code из docs/observability.md.
func Metrics(mp metric.MeterProvider) (grpc.UnaryServerInterceptor, error) {
	duration, err := mp.Meter(meterName).Float64Histogram("rpc.server.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Длительность обработки входящего gRPC-вызова."),
		metric.WithExplicitBucketBoundaries(durationBuckets...))
	if err != nil {
		return nil, fmt.Errorf("rpc.server.duration: %w", err)
	}

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		code := status.Code(err)
		duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
			attribute.String("rpc.method", info.FullMethod),
			attribute.String("rpc.grpc.status_code", code.String()),
		))
		return resp, err
	}, nil
}
