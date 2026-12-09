// Package server собирает gRPC-сервер TripService: адаптер к сгенерированному
// TripServiceServer, interceptor'ы, трассировку otelgrpc, health и reflection.
package server

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/interceptor"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/addposition"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/create"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/finish"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/get"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/listpositions"
	"github.com/redukeee-hse/avitoService/internal/grpc/trip/watchpositions"
)

// Handlers — хендлеры gRPC-методов, которые собирает container.
type Handlers struct {
	Create         *create.Handler
	Get            *get.Handler
	Finish         *finish.Handler
	AddPosition    *addposition.Handler
	ListPositions  *listpositions.Handler
	WatchPositions *watchpositions.Handler
}

type tripServer struct {
	tripv1.UnimplementedTripServiceServer
	h Handlers
}

var _ tripv1.TripServiceServer = (*tripServer)(nil)

func (s *tripServer) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.h.Create.Handle(ctx, req)
}

func (s *tripServer) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.h.Get.Handle(ctx, req)
}

func (s *tripServer) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.h.Finish.Handle(ctx, req)
}

func (s *tripServer) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.h.AddPosition.Handle(ctx, req)
}

func (s *tripServer) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.h.ListPositions.Handle(ctx, req)
}

func (s *tripServer) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	return s.h.WatchPositions.Handle(req, stream)
}

// New создаёт настроенный *grpc.Server с otelgrpc, interceptor'ами
// (Logging → Metrics → Recover), grpc_health_v1 и reflection.
func New(
	h Handlers,
	tp trace.TracerProvider,
	mp metric.MeterProvider,
	prop propagation.TextMapPropagator,
	log *slog.Logger,
) (*grpc.Server, error) {
	metricsInterceptor, err := interceptor.Metrics(mp)
	if err != nil {
		return nil, err
	}

	srv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler(
			otelgrpc.WithTracerProvider(tp),
			otelgrpc.WithPropagators(prop),
			// Метрику rpc.server.duration пишем своим interceptor.Metrics.
			otelgrpc.WithMeterProvider(noop.NewMeterProvider()),
		)),
		// Recover внутри Logging и Metrics: паника превращается в codes.Internal
		// и попадает в обе обёртки штатным err.
		grpc.ChainUnaryInterceptor(
			interceptor.Logging(log),
			metricsInterceptor,
			interceptor.Recover(log),
		),
	)

	tripv1.RegisterTripServiceServer(srv, &tripServer{h: h})

	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, healthSrv)

	reflection.Register(srv)

	return srv, nil
}
