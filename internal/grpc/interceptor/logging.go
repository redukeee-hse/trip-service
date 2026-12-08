package interceptor

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type internalErrSlotKey struct{}

type internalErrSlot struct {
	err error
}

// ReportError сохраняет внутреннюю ошибку (например, ошибку БД) для записи
// в лог Logging-интерцептора, не отдавая её детали gRPC-клиенту.
func ReportError(ctx context.Context, err error) {
	if s, ok := ctx.Value(internalErrSlotKey{}).(*internalErrSlot); ok {
		s.err = err
	}
}

// Logging пишет одну структурную запись на каждый входящий gRPC-вызов.
// Уровень Error — только для серверных сбоев (Internal, Unknown, DataLoss);
// клиентские ошибки (InvalidArgument, NotFound и т. д.) пишутся с Info.
func Logging(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		slot := &internalErrSlot{}
		ctx = context.WithValue(ctx, internalErrSlotKey{}, slot)

		resp, err := handler(ctx, req)

		code := status.Code(err)
		level := slog.LevelInfo
		attrs := []slog.Attr{
			slog.String("method", info.FullMethod),
			slog.String("code", code.String()),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		}
		if isServerError(code) {
			level = slog.LevelError
			switch {
			case slot.err != nil:
				attrs = append(attrs, slog.String("error", slot.err.Error()))
			case err != nil:
				attrs = append(attrs, slog.String("error", err.Error()))
			}
		}
		log.LogAttrs(ctx, level, "grpc handled", attrs...)
		return resp, err
	}
}

func isServerError(code codes.Code) bool {
	switch code {
	case codes.Internal, codes.Unknown, codes.DataLoss:
		return true
	default:
		return false
	}
}
