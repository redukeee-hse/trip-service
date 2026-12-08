package domainerror_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	"github.com/redukeee-hse/avitoService/internal/grpc/domainerror"
	"github.com/redukeee-hse/avitoService/internal/usecase/trip/create"
)

func TestError(t *testing.T) {
	t.Parallel()

	dbErr := errors.New("pq: password authentication failed")

	cases := []struct {
		name         string
		err          error
		wantCode     codes.Code
		wantContains string
		mustNotLeak  string
	}{
		{
			name:         "validation error",
			err:          fmt.Errorf("wrap: %w", &trip.ValidationError{Field: "price", Reason: "must be >= 0"}),
			wantCode:     codes.InvalidArgument,
			wantContains: "price",
		},
		{
			name:     "not found",
			err:      fmt.Errorf("get trip: %w", trip.ErrTripNotFound),
			wantCode: codes.NotFound,
		},
		{
			name:     "trip completed",
			err:      fmt.Errorf("finish: %w", trip.ErrTripCompleted),
			wantCode: codes.FailedPrecondition,
		},
		{
			name:     "driver busy",
			err:      fmt.Errorf("create: %w", trip.ErrDriverBusy),
			wantCode: codes.AlreadyExists,
		},
		{
			name:     "idempotency conflict",
			err:      fmt.Errorf("create: %w", create.ErrIdempotencyConflict),
			wantCode: codes.AlreadyExists,
		},
		{
			name:        "unknown db error hides details",
			err:         dbErr,
			wantCode:    codes.Internal,
			mustNotLeak: "password",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := domainerror.Error(tc.err)
			st, ok := status.FromError(got)
			if !ok {
				t.Fatalf("expected gRPC status error, got %v", got)
			}
			if st.Code() != tc.wantCode {
				t.Errorf("code = %v, want %v", st.Code(), tc.wantCode)
			}
			if tc.wantContains != "" && !strings.Contains(st.Message(), tc.wantContains) {
				t.Errorf("message = %q, want substring %q", st.Message(), tc.wantContains)
			}
			if tc.mustNotLeak != "" && strings.Contains(st.Message(), tc.mustNotLeak) {
				t.Errorf("message = %q leaked internal detail %q", st.Message(), tc.mustNotLeak)
			}
		})
	}
}
