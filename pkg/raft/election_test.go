package raft

import (
	"context"
	"testing"
	"time"
)

// ─── State transitions ────────────────────────────────────────────────────────

func TestBecomeFollower_ClearsVoteAndUpdatesTermAndState(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.resetElectionTimer()

	node.mu.Lock()
	node.state = Leader
	node.currentTerm = 3
	node.votedFor = "node1"
	node.becomeFollower(7)
	node.mu.Unlock()

	if node.GetState() != Follower {
		t.Fatalf("expected Follower, got %s", node.GetState())
	}
	if node.CurrentTerm() != 7 {
		t.Fatalf("expected term 7, got %d", node.CurrentTerm())
	}
	node.mu.RLock()
	votedFor := node.votedFor
	node.mu.RUnlock()
	if votedFor != "" {
		t.Fatalf("expected votedFor cleared, got %q", votedFor)
	}
}

func TestBecomeCandidate_IncrementsTerm_VotesForSelf(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.resetElectionTimer()

	node.mu.Lock()
	node.currentTerm = 4
	node.becomeCandidate()
	node.mu.Unlock()

	if node.GetState() != Candidate {
		t.Fatalf("expected Candidate, got %s", node.GetState())
	}
	if node.CurrentTerm() != 5 {
		t.Fatalf("expected term incremented to 5, got %d", node.CurrentTerm())
	}
	node.mu.RLock()
	votedFor := node.votedFor
	node.mu.RUnlock()
	if votedFor != "node1" {
		t.Fatalf("expected votedFor=node1, got %q", votedFor)
	}
}

// ─── Single-node cluster ─────────────────────────────────────────────────────

func TestSingleNode_BecomesLeaderOnStart(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.Start()
	defer node.Stop()

	select {
	case isLeader := <-node.LeaderCh():
		if !isLeader {
			t.Fatal("expected node to become leader")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for leader election")
	}

	if !node.IsLeader() {
		t.Fatal("expected IsLeader() = true")
	}
}

func TestSingleNode_ProposeCommitsAndApplies(t *testing.T) {
	node, _, sm := newTestNode("node1", nil)
	node.Start()
	defer node.Stop()

	// Wait to become leader
	select {
	case <-node.LeaderCh():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for leader election")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := node.Propose(ctx, []byte(`{"type":"test","id":1}`)); err != nil {
		t.Fatalf("unexpected Propose error: %v", err)
	}

	// Command must be applied after Propose returns
	if !waitFor(2*time.Second, func() bool { return sm.commandCount() == 1 }) {
		t.Fatalf("expected 1 applied command, got %d", sm.commandCount())
	}
}

func TestSingleNode_MultipleProposalsInOrder(t *testing.T) {
	node, _, sm := newTestNode("node1", nil)
	node.Start()
	defer node.Stop()

	select {
	case <-node.LeaderCh():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for leader")
	}

	ctx := context.Background()
	const n = 5
	for i := 0; i < n; i++ {
		if err := node.Propose(ctx, []byte("cmd")); err != nil {
			t.Fatalf("Propose %d failed: %v", i, err)
		}
	}

	if !waitFor(2*time.Second, func() bool { return sm.commandCount() == n }) {
		t.Fatalf("expected %d applied commands, got %d", n, sm.commandCount())
	}
}

// ─── Non-leader rejects proposals ────────────────────────────────────────────

func TestPropose_NonLeaderReturnsErrNotLeader(t *testing.T) {
	// Node with peers but transport not set → stays follower
	node, _, _ := newTestNode("node1", map[string]string{"peer1": "localhost:9001"})

	ctx := context.Background()
	err := node.Propose(ctx, []byte("cmd"))
	if err != ErrNotLeader {
		t.Fatalf("expected ErrNotLeader, got %v", err)
	}
}

// ─── Multi-node election with mock transport ──────────────────────────────────

func TestElection_WinsWithMajorityVotes(t *testing.T) {
	transport := &mockTransport{}
	// All peers grant votes
	transport.requestVoteFunc = func(ctx context.Context, peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
		return &RequestVoteResponse{Term: req.Term, VoteGranted: true}, nil
	}
	// Heartbeats from leader succeed
	transport.appendEntriesFunc = func(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
		return &AppendEntriesResponse{Term: req.Term, Success: true}, nil
	}

	peers := map[string]string{
		"peer1": "localhost:9001",
		"peer2": "localhost:9002",
	}
	node, _, _ := newTestNode("node1", peers)
	node.SetTransport(transport)
	node.Start()
	defer node.Stop()

	select {
	case isLeader := <-node.LeaderCh():
		if !isLeader {
			t.Fatal("expected node to become leader")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for leader election")
	}
}

func TestElection_StepsDownWhenPeerReturnsHigherTerm(t *testing.T) {
	transport := &mockTransport{}
	// Peer returns a much higher term → node must step down
	transport.requestVoteFunc = func(ctx context.Context, peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
		return &RequestVoteResponse{Term: req.Term + 10, VoteGranted: false}, nil
	}

	node, _, _ := newTestNode("node1", map[string]string{"peer1": "localhost:9001"})
	node.SetTransport(transport)

	// Trigger election directly
	node.resetElectionTimer()
	node.startElection()

	// Election goroutines run async; wait for step-down
	if !waitFor(500*time.Millisecond, func() bool {
		return node.GetState() == Follower
	}) {
		t.Fatalf("expected node to step down to Follower, still in %s", node.GetState())
	}
}

func TestElection_RemainsFollowerWithoutMajority(t *testing.T) {
	transport := &mockTransport{}
	// All peers deny vote
	transport.requestVoteFunc = func(ctx context.Context, peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
		return &RequestVoteResponse{Term: req.Term, VoteGranted: false}, nil
	}

	peers := map[string]string{
		"peer1": "localhost:9001",
		"peer2": "localhost:9002",
	}
	node, _, _ := newTestNode("node1", peers)
	node.SetTransport(transport)

	node.resetElectionTimer()
	node.startElection()

	// After election attempt, node has no majority → should stay Candidate or fall back
	time.Sleep(150 * time.Millisecond)
	state := node.GetState()
	if state == Leader {
		t.Fatal("node should not become leader without majority votes")
	}
}

// ─── Stats ───────────────────────────────────────────────────────────────────

func TestStats_ReflectsNodeState(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.Start()
	defer node.Stop()

	select {
	case <-node.LeaderCh():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for leader election")
	}

	stats := node.Stats()
	if stats.ID != "node1" {
		t.Fatalf("expected ID node1, got %s", stats.ID)
	}
	if stats.State != "LEADER" {
		t.Fatalf("expected state LEADER, got %s", stats.State)
	}
	if stats.Term == 0 {
		t.Fatal("expected term > 0 after election")
	}
}
