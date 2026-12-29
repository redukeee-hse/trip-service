package push_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/redukeee-hse/avitoService/internal/gateway/push"
	pushv1 "github.com/redukeee-hse/avitoService/internal/generated/push/v1"
)

type fakePushServer struct {
	pushv1.UnimplementedPushServiceServer

	mu      sync.Mutex
	handler func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s *fakePushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	s.mu.Lock()
	h := s.handler
	s.mu.Unlock()
	return h(ctx, req)
}

func startFakePush(
	t *testing.T,
	timeout time.Duration,
	h func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error),
) (*push.Client, *tracetest.InMemoryExporter, *sdkmetric.ManualReader) {
	t.Helper()

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(srv, &fakePushServer{handler: h})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	spanExp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	prop := propagation.TraceContext{}
	client, err := push.New(
		"passthrough:///bufnet",
		timeout,
		tp,
		mp,
		prop,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatalf("push.New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	return client, spanExp, reader
}

func TestClient_RequestPosition_SuccessAndTelemetry(t *testing.T) {
	t.Parallel()

	var gotReq *pushv1.SendPushRequest
	var gotTraceparent string

	client, spanExp, reader := startFakePush(t, time.Second, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		gotReq = req
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if vals := md.Get("traceparent"); len(vals) > 0 {
				gotTraceparent = vals[0]
			}
		}
		return &pushv1.SendPushResponse{
			MessageId:  "msg-1",
			AcceptedAt: timestamppb.Now(),
		}, nil
	})

	tripID := uuid.New()
	driverID := uuid.New()
	if err := client.RequestPosition(context.Background(), tripID, driverID); err != nil {
		t.Fatalf("RequestPosition: %v", err)
	}

	if gotReq == nil {
		t.Fatal("SendPush was not called")
	}
	if _, err := uuid.Parse(gotReq.GetRequestId()); err != nil {
		t.Errorf("request_id = %q, want valid UUID", gotReq.GetRequestId())
	}
	if gotReq.GetRecipientId() != driverID.String() {
		t.Errorf("recipient_id = %q, want %q", gotReq.GetRecipientId(), driverID)
	}
	if gotReq.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION {
		t.Errorf("kind = %v, want PUSH_KIND_REQUEST_POSITION", gotReq.GetKind())
	}
	if gotReq.GetData()["trip_id"] != tripID.String() {
		t.Errorf("data[trip_id] = %q, want %q", gotReq.GetData()["trip_id"], tripID)
	}
	if gotTraceparent == "" {
		t.Error("traceparent metadata not propagated to push service")
	}
	if len(spanExp.GetSpans()) == 0 {
		t.Error("expected client span to be recorded")
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	if !hasClientDurationMetric(rm, codes.OK.String()) {
		t.Error("expected rpc.client.duration metric with rpc.grpc.status_code=OK")
	}
}

func TestClient_RequestPosition_StatusMapping(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		grpcCode codes.Code
		wantErr  error
	}{
		{"unavailable", codes.Unavailable, push.ErrUnavailable},
		{"deadline_exceeded", codes.DeadlineExceeded, push.ErrUnavailable},
		{"resource_exhausted", codes.ResourceExhausted, push.ErrUnavailable},
		{"invalid_argument", codes.InvalidArgument, push.ErrRejected},
		{"permission_denied", codes.PermissionDenied, push.ErrRejected},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client, _, reader := startFakePush(t, time.Second, func(_ context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				return nil, status.Error(tc.grpcCode, "boom")
			})

			err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.grpcCode.String()) {
				t.Errorf("err = %q, want gRPC code %q included", err.Error(), tc.grpcCode.String())
			}

			var rm metricdata.ResourceMetrics
			if err := reader.Collect(context.Background(), &rm); err != nil {
				t.Fatalf("collect metrics: %v", err)
			}
			if !hasClientDurationMetric(rm, tc.grpcCode.String()) {
				t.Errorf("expected rpc.client.duration with status_code=%s", tc.grpcCode.String())
			}
		})
	}
}

func TestClient_RequestPosition_Timeout(t *testing.T) {
	t.Parallel()

	client, _, _ := startFakePush(t, 30*time.Millisecond, func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	})

	err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
	if !errors.Is(err, push.ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable on timeout", err)
	}
}

func hasClientDurationMetric(rm metricdata.ResourceMetrics, wantCode string) bool {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "rpc.client.duration" {
				continue
			}
			hist, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				continue
			}
			for _, dp := range hist.DataPoints {
				method, okMethod := dp.Attributes.Value("rpc.method")
				code, okCode := dp.Attributes.Value("rpc.grpc.status_code")
				if okMethod && okCode &&
					method.AsString() == pushv1.PushService_SendPush_FullMethodName &&
					code.AsString() == wantCode &&
					dp.Count > 0 {
					return true
				}
			}
		}
	}
	return false
}
