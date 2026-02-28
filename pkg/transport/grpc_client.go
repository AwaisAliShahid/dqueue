package transport

import (
	"context"
	"sync"
	"time"

	"github.com/AwaisAliShahid/dqueue/pkg/raft"
	pb "github.com/AwaisAliShahid/dqueue/proto"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// GRPCClient implements raft.Transport for gRPC communication
type GRPCClient struct {
	mu      sync.RWMutex
	peers   map[string]string // peerID -> address
	clients map[string]pb.RaftServiceClient
	conns   map[string]*grpc.ClientConn
}

// NewGRPCClient creates a new gRPC client for Raft communication
func NewGRPCClient(peers map[string]string) *GRPCClient {
	return &GRPCClient{
		peers:   peers,
		clients: make(map[string]pb.RaftServiceClient),
		conns:   make(map[string]*grpc.ClientConn),
	}
}

// Connect establishes connections to all peers
func (c *GRPCClient) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for peerID, addr := range c.peers {
		if err := c.connectToPeer(peerID, addr); err != nil {
			log.Warn().
				Str("peer", peerID).
				Str("addr", addr).
				Err(err).
				Msg("Failed to connect to peer")
		}
	}

	return nil
}

func (c *GRPCClient) connectToPeer(peerID, addr string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return err
	}

	c.conns[peerID] = conn
	c.clients[peerID] = pb.NewRaftServiceClient(conn)

	log.Debug().
		Str("peer", peerID).
		Str("addr", addr).
		Msg("Connected to peer")

	return nil
}

func (c *GRPCClient) getClient(peerID string) (pb.RaftServiceClient, error) {
	c.mu.RLock()
	client, ok := c.clients[peerID]
	c.mu.RUnlock()

	if ok {
		return client, nil
	}

	// Try to connect
	c.mu.Lock()
	defer c.mu.Unlock()

	// Double-check
	if client, ok := c.clients[peerID]; ok {
		return client, nil
	}

	addr, ok := c.peers[peerID]
	if !ok {
		return nil, raft.ErrNotLeader
	}

	if err := c.connectToPeer(peerID, addr); err != nil {
		return nil, err
	}

	return c.clients[peerID], nil
}

// RequestVote sends a RequestVote RPC to a peer
func (c *GRPCClient) RequestVote(ctx context.Context, peerID string, req *raft.RequestVoteRequest) (*raft.RequestVoteResponse, error) {
	client, err := c.getClient(peerID)
	if err != nil {
		return nil, err
	}

	pbReq := &pb.RequestVoteRequest{
		Term:         req.Term,
		CandidateId:  req.CandidateID,
		LastLogIndex: req.LastLogIndex,
		LastLogTerm:  req.LastLogTerm,
	}

	resp, err := client.RequestVote(ctx, pbReq)
	if err != nil {
		return nil, err
	}

	return &raft.RequestVoteResponse{
		Term:        resp.Term,
		VoteGranted: resp.VoteGranted,
	}, nil
}

// AppendEntries sends an AppendEntries RPC to a peer
func (c *GRPCClient) AppendEntries(ctx context.Context, peerID string, req *raft.AppendEntriesRequest) (*raft.AppendEntriesResponse, error) {
	client, err := c.getClient(peerID)
	if err != nil {
		return nil, err
	}

	entries := make([]*pb.LogEntry, len(req.Entries))
	for i, e := range req.Entries {
		entries[i] = &pb.LogEntry{
			Index:   e.Index,
			Term:    e.Term,
			Command: e.Command,
		}
	}

	pbReq := &pb.AppendEntriesRequest{
		Term:         req.Term,
		LeaderId:     req.LeaderID,
		PrevLogIndex: req.PrevLogIndex,
		PrevLogTerm:  req.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: req.LeaderCommit,
	}

	resp, err := client.AppendEntries(ctx, pbReq)
	if err != nil {
		return nil, err
	}

	return &raft.AppendEntriesResponse{
		Term:          resp.Term,
		Success:       resp.Success,
		ConflictIndex: resp.ConflictIndex,
		ConflictTerm:  resp.ConflictTerm,
	}, nil
}

// InstallSnapshot sends a snapshot to a peer
func (c *GRPCClient) InstallSnapshot(ctx context.Context, peerID string, req *raft.InstallSnapshotRequest) (*raft.InstallSnapshotResponse, error) {
	client, err := c.getClient(peerID)
	if err != nil {
		return nil, err
	}

	pbReq := &pb.InstallSnapshotRequest{
		Term:              req.Term,
		LeaderId:          req.LeaderID,
		LastIncludedIndex: req.LastIncludedIndex,
		LastIncludedTerm:  req.LastIncludedTerm,
		Data:              req.Data,
	}

	resp, err := client.InstallSnapshot(ctx, pbReq)
	if err != nil {
		return nil, err
	}

	return &raft.InstallSnapshotResponse{
		Term: resp.Term,
	}, nil
}

// Close closes all connections
func (c *GRPCClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for peerID, conn := range c.conns {
		if err := conn.Close(); err != nil {
			log.Warn().Str("peer", peerID).Err(err).Msg("Error closing connection")
		}
	}

	c.clients = make(map[string]pb.RaftServiceClient)
	c.conns = make(map[string]*grpc.ClientConn)

	return nil
}
