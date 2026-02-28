package transport

import (
	"context"

	"github.com/AwaisAliShahid/dqueue/pkg/raft"
	pb "github.com/AwaisAliShahid/dqueue/proto"
	"google.golang.org/grpc"
)

// GRPCTransport handles gRPC communication for Raft RPCs
type GRPCTransport struct {
	pb.UnimplementedRaftServiceServer
	node *raft.Node
}

// NewGRPCTransport creates a new gRPC transport for Raft
func NewGRPCTransport(node *raft.Node) *GRPCTransport {
	return &GRPCTransport{
		node: node,
	}
}

// RegisterRaftServer registers the Raft gRPC service
func RegisterRaftServer(server *grpc.Server, transport *GRPCTransport) {
	pb.RegisterRaftServiceServer(server, transport)
}

// RequestVote handles the RequestVote RPC
func (t *GRPCTransport) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	raftReq := &raft.RequestVoteRequest{
		Term:         req.Term,
		CandidateID:  req.CandidateId,
		LastLogIndex: req.LastLogIndex,
		LastLogTerm:  req.LastLogTerm,
	}

	resp := t.node.HandleRequestVote(raftReq)

	return &pb.RequestVoteResponse{
		Term:        resp.Term,
		VoteGranted: resp.VoteGranted,
	}, nil
}

// AppendEntries handles the AppendEntries RPC
func (t *GRPCTransport) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	entries := make([]raft.LogEntry, len(req.Entries))
	for i, e := range req.Entries {
		entries[i] = raft.LogEntry{
			Index:   e.Index,
			Term:    e.Term,
			Command: e.Command,
		}
	}

	raftReq := &raft.AppendEntriesRequest{
		Term:         req.Term,
		LeaderID:     req.LeaderId,
		PrevLogIndex: req.PrevLogIndex,
		PrevLogTerm:  req.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: req.LeaderCommit,
	}

	resp := t.node.HandleAppendEntries(raftReq)

	return &pb.AppendEntriesResponse{
		Term:          resp.Term,
		Success:       resp.Success,
		ConflictIndex: resp.ConflictIndex,
		ConflictTerm:  resp.ConflictTerm,
	}, nil
}

// InstallSnapshot handles the InstallSnapshot RPC
func (t *GRPCTransport) InstallSnapshot(ctx context.Context, req *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	raftReq := &raft.InstallSnapshotRequest{
		Term:              req.Term,
		LeaderID:          req.LeaderId,
		LastIncludedIndex: req.LastIncludedIndex,
		LastIncludedTerm:  req.LastIncludedTerm,
		Data:              req.Data,
	}

	resp := t.node.HandleInstallSnapshot(raftReq)

	return &pb.InstallSnapshotResponse{
		Term: resp.Term,
	}, nil
}
