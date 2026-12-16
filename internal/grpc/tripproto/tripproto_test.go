package tripproto_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
	"github.com/redukeee-hse/avitoService/internal/grpc/tripproto"
)

func TestTripRoundTrip(t *testing.T) {
	t.Parallel()

	started := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	lastPos := started.Add(10 * time.Minute)
	finished := started.Add(15 * time.Minute)

	cases := []struct {
		name string
		in   trip.Trip
	}{
		{
			name: "active without finished_at",
			in: trip.Trip{
				ID:         uuid.New(),
				UserID:     uuid.New(),
				DriverID:   uuid.New(),
				StartPoint: trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
				EndPoint:   trip.Coordinates{Latitude: 59.92, Longitude: 30.36},
				Price:      1450,
				Status:     trip.StatusActive,
				StartedAt:  started,
			},
		},
		{
			name: "completed with finished_at and last_position_at",
			in: trip.Trip{
				ID:             uuid.New(),
				UserID:         uuid.New(),
				DriverID:       uuid.New(),
				StartPoint:     trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
				EndPoint:       trip.Coordinates{Latitude: 55.76, Longitude: 37.62},
				Price:          500,
				Status:         trip.StatusCompleted,
				StartedAt:      started,
				FinishedAt:     &finished,
				LastPositionAt: &lastPos,
			},
		},
		{
			name: "zero started_at stays nil in proto",
			in: trip.Trip{
				ID:       uuid.New(),
				UserID:   uuid.New(),
				DriverID: uuid.New(),
				Status:   trip.StatusActive,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			pb := tripproto.TripToProto(tc.in)
			if tc.in.StartedAt.IsZero() && pb.GetStartedAt() != nil {
				t.Errorf("zero StartedAt must map to nil Timestamp, got %v", pb.GetStartedAt())
			}
			if tc.in.FinishedAt == nil && pb.GetFinishedAt() != nil {
				t.Errorf("nil FinishedAt must map to nil Timestamp, got %v", pb.GetFinishedAt())
			}
			if tc.in.LastPositionAt == nil && pb.GetLastPositionAt() != nil {
				t.Errorf("nil LastPositionAt must map to nil Timestamp, got %v", pb.GetLastPositionAt())
			}

			got, err := tripproto.TripFromProto(pb)
			if err != nil {
				t.Fatalf("TripFromProto: %v", err)
			}
			if got.ID != tc.in.ID || got.UserID != tc.in.UserID || got.DriverID != tc.in.DriverID {
				t.Errorf("ids mismatch: got %+v, want %+v", got, tc.in)
			}
			if got.StartPoint != tc.in.StartPoint || got.EndPoint != tc.in.EndPoint || got.Price != tc.in.Price || got.Status != tc.in.Status {
				t.Errorf("fields mismatch: got %+v, want %+v", got, tc.in)
			}
			if !got.StartedAt.Equal(tc.in.StartedAt) {
				t.Errorf("StartedAt = %v, want %v", got.StartedAt, tc.in.StartedAt)
			}
			if (got.FinishedAt == nil) != (tc.in.FinishedAt == nil) {
				t.Fatalf("FinishedAt nil mismatch: got %v, want %v", got.FinishedAt, tc.in.FinishedAt)
			}
			if got.FinishedAt != nil && !got.FinishedAt.Equal(*tc.in.FinishedAt) {
				t.Errorf("FinishedAt = %v, want %v", *got.FinishedAt, *tc.in.FinishedAt)
			}
			if (got.LastPositionAt == nil) != (tc.in.LastPositionAt == nil) {
				t.Fatalf("LastPositionAt nil mismatch: got %v, want %v", got.LastPositionAt, tc.in.LastPositionAt)
			}
			if got.LastPositionAt != nil && !got.LastPositionAt.Equal(*tc.in.LastPositionAt) {
				t.Errorf("LastPositionAt = %v, want %v", *got.LastPositionAt, *tc.in.LastPositionAt)
			}
		})
	}
}

func TestPositionRoundTripAndNilCases(t *testing.T) {
	t.Parallel()

	recorded := time.Date(2026, 11, 10, 12, 5, 0, 0, time.UTC)
	in := trip.Position{
		ID:          42,
		TripID:      uuid.New(),
		Coordinates: trip.Coordinates{Latitude: 59.935, Longitude: 30.335},
		RecordedAt:  recorded,
	}

	pb := tripproto.PositionToProto(in)
	got, err := tripproto.PositionFromProto(pb)
	if err != nil {
		t.Fatalf("PositionFromProto: %v", err)
	}
	if got != in {
		t.Errorf("got %+v, want %+v", got, in)
	}

	if _, err := tripproto.TripFromProto(nil); err == nil {
		t.Error("expected error on nil Trip")
	}
	if _, err := tripproto.PositionFromProto(nil); err == nil {
		t.Error("expected error on nil Position")
	}
	if _, err := tripproto.CoordsFromProto(nil); err == nil {
		t.Error("expected error on nil Coordinates")
	}
	if s := tripproto.StatusToProto("unknown"); s != tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
		t.Errorf("unknown status = %v, want UNSPECIFIED", s)
	}
	if s := tripproto.StatusFromProto(tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED); s != "" {
		t.Errorf("UNSPECIFIED = %q, want empty", s)
	}
}
