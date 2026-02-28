package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/AwaisAliShahid/dqueue/internal/config"
	"github.com/AwaisAliShahid/dqueue/pkg/queue"
	"github.com/AwaisAliShahid/dqueue/pkg/raft"
	"github.com/AwaisAliShahid/dqueue/pkg/storage"
	"github.com/AwaisAliShahid/dqueue/pkg/transport"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
)

var (
	Version   = "dev"
	BuildTime = "unknown"
)

func main() {
	// Parse command line flags
	cfg := config.Config{}
	flag.StringVar(&cfg.NodeID, "id", "", "Node ID (required)")
	flag.StringVar(&cfg.DataDir, "data-dir", "./data", "Data directory for WAL and snapshots")
	flag.StringVar(&cfg.HTTPAddr, "http-addr", ":8080", "HTTP API address")
	flag.StringVar(&cfg.GRPCAddr, "grpc-addr", ":9090", "gRPC address for Raft")
	flag.StringVar(&cfg.Peers, "peers", "", "Comma-separated list of peer addresses (id=grpc_addr)")
	flag.DurationVar(&cfg.LeaseTimeout, "lease-timeout", 30*time.Second, "Task lease timeout (visibility timeout)")
	flag.IntVar(&cfg.MaxRetries, "max-retries", 3, "Maximum task retries before dead-letter")
	flag.BoolVar(&cfg.Bootstrap, "bootstrap", false, "Bootstrap a new cluster (first node only)")
	showVersion := flag.Bool("version", false, "Show version")
	flag.Parse()

	if *showVersion {
		fmt.Printf("dqueue %s (built %s)\n", Version, BuildTime)
		os.Exit(0)
	}

	// Setup logging
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	if cfg.NodeID == "" {
		log.Fatal().Msg("--id flag is required")
	}

	log.Info().
		Str("version", Version).
		Str("node_id", cfg.NodeID).
		Str("http_addr", cfg.HTTPAddr).
		Str("grpc_addr", cfg.GRPCAddr).
		Msg("Starting dqueue node")

	// Create data directory
	nodeDataDir := fmt.Sprintf("%s/%s", cfg.DataDir, cfg.NodeID)
	if err := os.MkdirAll(nodeDataDir, 0755); err != nil {
		log.Fatal().Err(err).Msg("Failed to create data directory")
	}

	// Initialize storage (unified WAL for Raft log)
	wal, err := storage.NewWAL(nodeDataDir)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to initialize WAL")
	}
	defer wal.Close()

	// Initialize task queue (state is derived from Raft log via event sourcing)
	taskQueue := queue.NewQueue(cfg.LeaseTimeout, cfg.MaxRetries)

	// Parse peers
	peers := parsePeers(cfg.Peers)

	// Create state machine adapter
	stateMachine := &queueStateMachine{queue: taskQueue}

	// Initialize Raft node
	raftNode, err := raft.NewNode(raft.Config{
		ID:           cfg.NodeID,
		Peers:        peers,
		Storage:      wal,
		StateMachine: stateMachine,
		Bootstrap:    cfg.Bootstrap,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to initialize Raft node")
	}

	// Create gRPC transport for Raft communication
	grpcClient := transport.NewGRPCClient(peers)
	raftNode.SetTransport(grpcClient)

	// Start gRPC server for Raft RPCs
	grpcServer := grpc.NewServer()
	raftTransport := transport.NewGRPCTransport(raftNode)
	transport.RegisterRaftServer(grpcServer, raftTransport)

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		log.Fatal().Err(err).Str("addr", cfg.GRPCAddr).Msg("Failed to listen on gRPC address")
	}

	go func() {
		log.Info().Str("addr", cfg.GRPCAddr).Msg("gRPC server started")
		if err := grpcServer.Serve(grpcLis); err != nil {
			log.Fatal().Err(err).Msg("gRPC server failed")
		}
	}()

	// Give gRPC server time to start before connecting to peers
	time.Sleep(100 * time.Millisecond)

	// Connect to peers
	if err := grpcClient.Connect(); err != nil {
		log.Warn().Err(err).Msg("Failed to connect to some peers (will retry)")
	}

	// Start Raft node
	raftNode.Start()

	// Start lease scheduler
	scheduler := queue.NewScheduler(taskQueue, 1*time.Second)
	scheduler.Start()
	defer scheduler.Stop()

	// Watch for leadership changes to clear leases on step-down
	go func() {
		for isLeader := range raftNode.LeaderCh() {
			if !isLeader {
				// Stepped down from leader - clear all leases
				log.Info().Msg("Lost leadership, clearing leases")
				taskQueue.ClearLeases()
			}
		}
	}()

	// Initialize HTTP API
	httpAPI := transport.NewHTTPAPI(taskQueue, raftNode)
	httpServer := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: httpAPI.Handler(),
	}

	go func() {
		log.Info().Str("addr", cfg.HTTPAddr).Msg("HTTP server started")
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("HTTP server failed")
		}
	}()

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Info().Msg("Shutting down...")

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	raftNode.Stop()
	grpcClient.Close()
	grpcServer.GracefulStop()
	httpServer.Shutdown(ctx)

	log.Info().Msg("Shutdown complete")
}

func parsePeers(peersStr string) map[string]string {
	peers := make(map[string]string)
	if peersStr == "" {
		return peers
	}

	for _, p := range strings.Split(peersStr, ",") {
		parts := strings.SplitN(strings.TrimSpace(p), "=", 2)
		if len(parts) == 2 {
			peers[parts[0]] = parts[1]
		}
	}
	return peers
}

// queueStateMachine implements raft.StateMachine for the task queue
// Commands applied here are committed Raft log entries (event sourcing)
type queueStateMachine struct {
	queue *queue.Queue
}

func (sm *queueStateMachine) Apply(cmd []byte) error {
	return sm.queue.ApplyCommand(cmd)
}

func (sm *queueStateMachine) Snapshot() ([]byte, error) {
	return sm.queue.Snapshot()
}

func (sm *queueStateMachine) Restore(data []byte) error {
	return sm.queue.RestoreSnapshot(data)
}
