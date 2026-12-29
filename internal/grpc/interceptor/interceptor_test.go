package interceptor_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/redukeee-hse/avitoService/internal/grpc/interceptor"
)

func TestRecover_CatchesPanic(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))

	ic := interceptor.Recover(log)
	info := &grpc.UnaryServerInfo{FullMethod: "/tripgo.trip.v1.TripService/GetTrip"}

	_, err := ic(context.Background(), nil, info, func(context.Context, any) (any, error) {
		panic("boom")
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("code = %v, want Internal", status.Code(err))
	}
	if strings.Contains(err.Error(), "boom") {
		t.Errorf("panic details leaked to client: %q", err.Error())
	}
	if !strings.Contains(buf.String(), "grpc panic recovered") {
		t.Errorf("expected panic log, got %s", buf.String())
	}
}

func TestLogging_LevelsAndReportedError(t *testing.T) {
	t.Parallel()

	t.Run("client error is INFO", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&buf, nil))
		ic := interceptor.Logging(log)
		info := &grpc.UnaryServerInfo{FullMethod: "/tripgo.trip.v1.TripService/GetTrip"}

		_, _ = ic(context.Background(), nil, info, func(context.Context, any) (any, error) {
			return nil, status.Error(codes.NotFound, "trip not found")
		})

		var rec map[string]any
		if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
			t.Fatalf("unmarshal log: %v", err)
		}
		if rec["level"] != "INFO" || rec["code"] != codes.NotFound.String() {
			t.Errorf("got level=%v code=%v, want INFO/NotFound", rec["level"], rec["code"])
		}
	})

	t.Run("internal error is ERROR with reported details", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&buf, nil))
		ic := interceptor.Logging(log)
		info := &grpc.UnaryServerInfo{FullMethod: "/tripgo.trip.v1.TripService/CreateTrip"}

		_, _ = ic(context.Background(), nil, info, func(ctx context.Context, _ any) (any, error) {
			interceptor.ReportError(ctx, errors.New("db connection refused"))
			return nil, status.Error(codes.Internal, "internal server error")
		})

		var rec map[string]any
		if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
			t.Fatalf("unmarshal log: %v", err)
		}
		if rec["level"] != "ERROR" || rec["error"] != "db connection refused" {
			t.Errorf("got level=%v error=%v, want ERROR / db connection refused", rec["level"], rec["error"])
		}
	})
}

func TestMetrics_RecordsServerDuration(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	ic, err := interceptor.Metrics(mp)
	if err != nil {
		t.Fatalf("Metrics: %v", err)
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/tripgo.trip.v1.TripService/FinishTrip"}
	_, _ = ic(context.Background(), nil, info, func(context.Context, any) (any, error) {
		return "ok", nil
	})

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	found := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "rpc.server.duration" {
				found = true
			}
		}
	}
	if !found {
		t.Error("expected rpc.server.duration metric")
	}
}
