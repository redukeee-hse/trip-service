package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"time"
)

type PushConfig struct {
	URL            string        // PUSH_GRPC_ADDR
	RequestTimeout time.Duration // PUSH_REQUEST_TIMEOUT
}

func loadPush() (PushConfig, error) {
	addr := os.Getenv("PUSH_GRPC_ADDR")
	if addr == "" {
		return PushConfig{}, errors.New("PUSH_GRPC_ADDR не задан")
	}

	if host, port, err := net.SplitHostPort(addr); err != nil || host == "" || port == "" {
		return PushConfig{}, fmt.Errorf("PUSH_GRPC_ADDR должен быть вида host:port, получено %q", addr)
	}

	timeout, err := getDurationEnv("PUSH_REQUEST_TIMEOUT", time.Second)
	if err != nil {
		return PushConfig{}, err
	}

	return PushConfig{URL: addr, RequestTimeout: timeout}, nil
}
