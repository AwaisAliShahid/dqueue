package config

import "time"

// Config holds the configuration for a dqueue node
type Config struct {
	// NodeID is the unique identifier for this node
	NodeID string

	// DataDir is the directory for storing WAL and snapshots
	DataDir string

	// HTTPAddr is the address for the HTTP API
	HTTPAddr string

	// GRPCAddr is the address for gRPC (Raft communication)
	GRPCAddr string

	// Peers is a comma-separated list of peer addresses (id=grpc_addr)
	Peers string

	// LeaseTimeout is how long a worker can hold a task before it's re-queued
	LeaseTimeout time.Duration

	// MaxRetries is the maximum number of times a task can be retried
	MaxRetries int

	// Bootstrap indicates whether to bootstrap a new cluster
	Bootstrap bool
}

// DefaultConfig returns a config with sensible defaults
func DefaultConfig() Config {
	return Config{
		DataDir:      "./data",
		HTTPAddr:     ":8080",
		GRPCAddr:     ":9090",
		LeaseTimeout: 30 * time.Second,
		MaxRetries:   3,
		Bootstrap:    false,
	}
}
