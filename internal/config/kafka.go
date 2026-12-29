package config

import (
	"errors"
	"os"
	"strings"
)

type KafkaConfig struct {
	Brokers       []string // BROKER_BROKERS (через запятую)
	EventsTopic   string   // TRIP_EVENTS_TOPIC
	CommandsTopic string   // TRIP_COMMANDS_TOPIC
	DLQTopic      string   // TRIP_COMMANDS_DLQ_TOPIC
	ConsumerGroup string   // CONSUMER_GROUP
}

func loadKafka() (KafkaConfig, error) {
	raw := strings.TrimSpace(os.Getenv("BROKER_BROKERS"))
	if raw == "" {
		return KafkaConfig{}, errors.New("BROKER_BROKERS не задан")
	}

	parts := strings.Split(raw, ",")
	brokers := make([]string, 0, len(parts))
	for _, p := range parts {
		if b := strings.TrimSpace(p); b != "" {
			brokers = append(brokers, b)
		}
	}
	if len(brokers) == 0 {
		return KafkaConfig{}, errors.New("BROKER_BROKERS не содержит адресов")
	}

	return KafkaConfig{
		Brokers:       brokers,
		EventsTopic:   getStringEnv("TRIP_EVENTS_TOPIC", "trip.events.v1"),
		CommandsTopic: getStringEnv("TRIP_COMMANDS_TOPIC", "trip.commands.v1"),
		DLQTopic:      getStringEnv("TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1.dlq"),
		ConsumerGroup: getStringEnv("CONSUMER_GROUP", "trip-service"),
	}, nil
}
