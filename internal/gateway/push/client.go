// Package push — гейтвей в Push Service по gRPC
// (contracts/proto/push/v1/push.proto).
package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pushv1 "github.com/redukeee-hse/avitoService/internal/generated/push/v1"
)

type Client struct {
	conn     *grpc.ClientConn
	client   pushv1.PushServiceClient
	timeout  time.Duration
	duration metric.Float64Histogram
}

const meterName = "github.com/redukeee-hse/avitoService/internal/gateway/push"

var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// New создаёт gRPC-клиент Push Service. otelgrpc даёт спан на каждый вызов и
// передаёт соседу traceparent в метаданных.
func New(
	addr string,
	timeout time.Duration,
	tp trace.TracerProvider,
	mp metric.MeterProvider,
	prop propagation.TextMapPropagator,
	opts ...grpc.DialOption,
) (*Client, error) {
	duration, err := mp.Meter(meterName).Float64Histogram("rpc.client.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Длительность исходящего gRPC-вызова."),
		metric.WithExplicitBucketBoundaries(durationBuckets...))
	if err != nil {
		return nil, fmt.Errorf("rpc.client.duration: %w", err)
	}

	dialOpts := make([]grpc.DialOption, 0, len(opts)+2)
	dialOpts = append(dialOpts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(
			otelgrpc.WithTracerProvider(tp),
			otelgrpc.WithPropagators(prop),
			otelgrpc.WithMeterProvider(noop.NewMeterProvider()),
		)),
	)
	dialOpts = append(dialOpts, opts...)

	conn, err := grpc.NewClient(addr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("push client: %w", err)
	}

	return &Client{
		conn:     conn,
		client:   pushv1.NewPushServiceClient(conn),
		timeout:  timeout,
		duration: duration,
	}, nil
}

// RequestPosition просит устройство водителя прислать координату. Одна
// попытка. Ошибки: ErrRejected, ErrUnavailable или ошибка транспорта.
func (c *Client) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	start := time.Now()

	_, err := c.client.SendPush(callCtx,
		&pushv1.SendPushRequest{
			RequestId:   uuid.NewString(),
			RecipientId: driverID.String(),
			Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
			Data:        map[string]string{"trip_id": tripID.String()},
		})

	code := status.Code(err)
	c.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
		attribute.String("rpc.method", pushv1.PushService_SendPush_FullMethodName),
		attribute.String("rpc.grpc.status_code", code.String()),
	))

	if err == nil {
		return nil
	}

	switch code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return fmt.Errorf("request position (%s): %w", code, ErrUnavailable)
	default:
		return fmt.Errorf("request position (%s): %w", code, ErrRejected)
	}
}

// Close закрывает простаивающие соединения. Вызывается после остановки воркеров.
func (c *Client) Close() error {
	return c.conn.Close()
}
