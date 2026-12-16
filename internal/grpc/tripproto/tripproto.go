// Package tripproto конвертирует доменные сущности поездки и координаты
// в protobuf-сообщения и обратно. Доменные типы про protobuf не знают.
package tripproto

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/redukeee-hse/avitoService/internal/domain/trip"
	tripv1 "github.com/redukeee-hse/avitoService/internal/generated/trip/v1"
)

// TripToProto переводит доменную поездку в proto-сообщение.
func TripToProto(t trip.Trip) *tripv1.Trip {
	out := &tripv1.Trip{
		Id:         t.ID.String(),
		UserId:     t.UserID.String(),
		DriverId:   t.DriverID.String(),
		StartPoint: CoordsToProto(t.StartPoint),
		EndPoint:   CoordsToProto(t.EndPoint),
		Price:      t.Price,
		Status:     StatusToProto(t.Status),
	}
	if !t.StartedAt.IsZero() {
		out.StartedAt = timestamppb.New(t.StartedAt)
	}
	if t.FinishedAt != nil && !t.FinishedAt.IsZero() {
		out.FinishedAt = timestamppb.New(*t.FinishedAt)
	}
	if t.LastPositionAt != nil && !t.LastPositionAt.IsZero() {
		out.LastPositionAt = timestamppb.New(*t.LastPositionAt)
	}
	return out
}

// TripFromProto переводит proto-поездку в доменную модель.
func TripFromProto(p *tripv1.Trip) (trip.Trip, error) {
	if p == nil {
		return trip.Trip{}, errors.New("trip is nil")
	}
	id, err := uuid.Parse(p.GetId())
	if err != nil {
		return trip.Trip{}, fmt.Errorf("invalid trip id: %w", err)
	}
	userID, err := uuid.Parse(p.GetUserId())
	if err != nil {
		return trip.Trip{}, fmt.Errorf("invalid user_id: %w", err)
	}
	driverID, err := uuid.Parse(p.GetDriverId())
	if err != nil {
		return trip.Trip{}, fmt.Errorf("invalid driver_id: %w", err)
	}
	start, err := CoordsFromProto(p.GetStartPoint())
	if err != nil {
		return trip.Trip{}, fmt.Errorf("start_point: %w", err)
	}
	end, err := CoordsFromProto(p.GetEndPoint())
	if err != nil {
		return trip.Trip{}, fmt.Errorf("end_point: %w", err)
	}

	var startedAt time.Time
	if ts := p.GetStartedAt(); ts != nil {
		startedAt = ts.AsTime().UTC()
	}
	var finishedAt *time.Time
	if ts := p.GetFinishedAt(); ts != nil {
		t := ts.AsTime().UTC()
		finishedAt = &t
	}
	var lastPositionAt *time.Time
	if ts := p.GetLastPositionAt(); ts != nil {
		t := ts.AsTime().UTC()
		lastPositionAt = &t
	}

	return trip.Trip{
		ID:             id,
		UserID:         userID,
		DriverID:       driverID,
		StartPoint:     start,
		EndPoint:       end,
		Price:          p.GetPrice(),
		Status:         StatusFromProto(p.GetStatus()),
		StartedAt:      startedAt,
		FinishedAt:     finishedAt,
		LastPositionAt: lastPositionAt,
	}, nil
}

// PositionToProto переводит доменную координату в proto-сообщение.
func PositionToProto(p trip.Position) *tripv1.Position {
	out := &tripv1.Position{
		Id:          p.ID,
		TripId:      p.TripID.String(),
		Coordinates: CoordsToProto(p.Coordinates),
	}
	if !p.RecordedAt.IsZero() {
		out.RecordedAt = timestamppb.New(p.RecordedAt)
	}
	return out
}

// PositionFromProto переводит proto-координату в доменную модель.
func PositionFromProto(p *tripv1.Position) (trip.Position, error) {
	if p == nil {
		return trip.Position{}, errors.New("position is nil")
	}
	tripID, err := uuid.Parse(p.GetTripId())
	if err != nil {
		return trip.Position{}, fmt.Errorf("invalid trip_id: %w", err)
	}
	coords, err := CoordsFromProto(p.GetCoordinates())
	if err != nil {
		return trip.Position{}, fmt.Errorf("coordinates: %w", err)
	}
	var recordedAt time.Time
	if ts := p.GetRecordedAt(); ts != nil {
		recordedAt = ts.AsTime().UTC()
	}
	return trip.Position{
		ID:          p.GetId(),
		TripID:      tripID,
		Coordinates: coords,
		RecordedAt:  recordedAt,
	}, nil
}

// CoordsToProto переводит доменные координаты в proto.
func CoordsToProto(c trip.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{
		Latitude:  c.Latitude,
		Longitude: c.Longitude,
	}
}

// CoordsFromProto проверяет наличие координат и переводит их в домен.
func CoordsFromProto(c *tripv1.Coordinates) (trip.Coordinates, error) {
	if c == nil {
		return trip.Coordinates{}, errors.New("coordinates are required")
	}
	return trip.Coordinates{
		Latitude:  c.GetLatitude(),
		Longitude: c.GetLongitude(),
	}, nil
}

// StatusToProto переводит доменный статус поездки в proto enum.
func StatusToProto(s trip.Status) tripv1.TripStatus {
	switch s {
	case trip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

// StatusFromProto переводит proto enum в доменный статус.
func StatusFromProto(s tripv1.TripStatus) trip.Status {
	switch s {
	case tripv1.TripStatus_TRIP_STATUS_ACTIVE:
		return trip.StatusActive
	case tripv1.TripStatus_TRIP_STATUS_COMPLETED:
		return trip.StatusCompleted
	default:
		return ""
	}
}
