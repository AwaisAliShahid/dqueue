package raft

import (
	"testing"
)

// ─── RequestVote ─────────────────────────────────────────────────────────────

func TestHandleRequestVote_GrantsVote(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)

	resp := node.HandleRequestVote(&RequestVoteRequest{
		Term:         1,
		CandidateID:  "candidate1",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})

	if !resp.VoteGranted {
		t.Fatal("expected vote to be granted")
	}
	if resp.Term != 1 {
		t.Fatalf("expected response term 1, got %d", resp.Term)
	}
}

func TestHandleRequestVote_RejectsStaleTerm(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.mu.Lock()
	node.currentTerm = 5
	node.mu.Unlock()

	resp := node.HandleRequestVote(&RequestVoteRequest{
		Term:        3,
		CandidateID: "candidate1",
	})

	if resp.VoteGranted {
		t.Fatal("expected vote denied: stale term")
	}
	if resp.Term != 5 {
		t.Fatalf("expected response term 5, got %d", resp.Term)
	}
}

func TestHandleRequestVote_NoDoubleVote(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)

	// Grant to candidate1
	resp1 := node.HandleRequestVote(&RequestVoteRequest{
		Term: 1, CandidateID: "candidate1",
	})
	if !resp1.VoteGranted {
		t.Fatal("expected vote granted to candidate1")
	}

	// Deny candidate2 in the same term
	resp2 := node.HandleRequestVote(&RequestVoteRequest{
		Term: 1, CandidateID: "candidate2",
	})
	if resp2.VoteGranted {
		t.Fatal("expected vote denied: already voted for candidate1")
	}
}

func TestHandleRequestVote_SameCandidateGrantedTwice(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)

	req := &RequestVoteRequest{Term: 1, CandidateID: "candidate1"}
	node.HandleRequestVote(req)
	resp := node.HandleRequestVote(req) // retransmit

	if !resp.VoteGranted {
		t.Fatal("expected vote granted again to same candidate")
	}
}

func TestHandleRequestVote_DeniesWhenCandidateLogBehind(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)

	// Give this node a more up-to-date log
	node.log.Append(LogEntry{Index: 1, Term: 3, Command: []byte("x")})

	// Candidate has empty log (term 0, index 0) — behind
	resp := node.HandleRequestVote(&RequestVoteRequest{
		Term:         5,
		CandidateID:  "behind-candidate",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})

	if resp.VoteGranted {
		t.Fatal("expected vote denied: candidate log is behind")
	}
}

func TestHandleRequestVote_HigherTermCausesStepDown(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.resetElectionTimer()
	node.mu.Lock()
	node.state = Candidate
	node.currentTerm = 3
	node.mu.Unlock()

	node.HandleRequestVote(&RequestVoteRequest{
		Term:        7,
		CandidateID: "new-candidate",
	})

	if node.GetState() != Follower {
		t.Fatalf("expected node to step down to Follower, got %s", node.GetState())
	}
	if node.CurrentTerm() != 7 {
		t.Fatalf("expected term 7, got %d", node.CurrentTerm())
	}
}

// ─── AppendEntries ───────────────────────────────────────────────────────────

func TestHandleAppendEntries_HeartbeatSucceeds(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)

	resp := node.HandleAppendEntries(&AppendEntriesRequest{
		Term:         1,
		LeaderID:     "leader1",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      nil,
		LeaderCommit: 0,
	})

	if !resp.Success {
		t.Fatal("expected heartbeat to succeed")
	}
}

func TestHandleAppendEntries_RejectsStaleTerm(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.mu.Lock()
	node.currentTerm = 5
	node.mu.Unlock()

	resp := node.HandleAppendEntries(&AppendEntriesRequest{
		Term:     3,
		LeaderID: "old-leader",
	})

	if resp.Success {
		t.Fatal("expected rejection of stale term AppendEntries")
	}
	if resp.Term != 5 {
		t.Fatalf("expected response term 5, got %d", resp.Term)
	}
}

func TestHandleAppendEntries_RejectsMissingPrevEntry(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	// Log is empty; prevLogIndex=3 doesn't exist

	resp := node.HandleAppendEntries(&AppendEntriesRequest{
		Term:         1,
		LeaderID:     "leader1",
		PrevLogIndex: 3,
		PrevLogTerm:  1,
		Entries:      []LogEntry{{Index: 4, Term: 1, Command: []byte("x")}},
	})

	if resp.Success {
		t.Fatal("expected rejection: missing prevLogIndex")
	}
	if resp.ConflictIndex == 0 {
		t.Fatal("expected ConflictIndex hint to be set")
	}
}

func TestHandleAppendEntries_AppendsNewEntries(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)

	resp := node.HandleAppendEntries(&AppendEntriesRequest{
		Term:     1,
		LeaderID: "leader1",
		Entries: []LogEntry{
			{Index: 1, Term: 1, Command: []byte("cmd1")},
			{Index: 2, Term: 1, Command: []byte("cmd2")},
		},
		PrevLogIndex: 0,
		PrevLogTerm:  0,
	})

	if !resp.Success {
		t.Fatal("expected AppendEntries to succeed")
	}
	if node.log.LastIndex() != 2 {
		t.Fatalf("expected log LastIndex 2, got %d", node.log.LastIndex())
	}
}

func TestHandleAppendEntries_AdvancesCommitIndexAndApplies(t *testing.T) {
	node, _, sm := newTestNode("node1", nil)

	// Append an entry
	node.HandleAppendEntries(&AppendEntriesRequest{
		Term:     1,
		LeaderID: "leader1",
		Entries:  []LogEntry{{Index: 1, Term: 1, Command: []byte("cmd1")}},
	})

	// Heartbeat advancing commit
	resp := node.HandleAppendEntries(&AppendEntriesRequest{
		Term:         1,
		LeaderID:     "leader1",
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		LeaderCommit: 1,
	})

	if !resp.Success {
		t.Fatal("expected heartbeat+commit to succeed")
	}
	if node.commitIndex != 1 {
		t.Fatalf("expected commitIndex 1, got %d", node.commitIndex)
	}

	// apply loop isn't running; drive it manually
	node.applyCommittedEntries()

	if sm.commandCount() != 1 {
		t.Fatalf("expected 1 applied command, got %d", sm.commandCount())
	}
}

func TestHandleAppendEntries_CandidateStepsDown(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.resetElectionTimer()
	node.mu.Lock()
	node.state = Candidate
	node.currentTerm = 1
	node.mu.Unlock()

	// Valid leader with same term → candidate must step down
	node.HandleAppendEntries(&AppendEntriesRequest{
		Term:     1,
		LeaderID: "real-leader",
	})

	if node.GetState() != Follower {
		t.Fatalf("expected candidate to step down to Follower, got %s", node.GetState())
	}
}

func TestHandleAppendEntries_TermMismatchReturnsConflictHint(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)

	// Log has three entries all at term 1
	node.HandleAppendEntries(&AppendEntriesRequest{
		Term:     1,
		LeaderID: "leader1",
		Entries: []LogEntry{
			{Index: 1, Term: 1},
			{Index: 2, Term: 1},
			{Index: 3, Term: 1},
		},
	})

	// Leader thinks prevLogTerm at index 3 is term 2 — we have term 1
	resp := node.HandleAppendEntries(&AppendEntriesRequest{
		Term:         2,
		LeaderID:     "leader1",
		PrevLogIndex: 3,
		PrevLogTerm:  2,
	})

	if resp.Success {
		t.Fatal("expected failure: prevLogTerm mismatch")
	}
	if resp.ConflictTerm == 0 && resp.ConflictIndex == 0 {
		t.Fatal("expected conflict hint (ConflictTerm or ConflictIndex) to be set")
	}
}

func TestHandleAppendEntries_HigherTermCausesStepDown(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.resetElectionTimer()
	node.mu.Lock()
	node.state = Leader
	node.currentTerm = 3
	node.mu.Unlock()

	node.HandleAppendEntries(&AppendEntriesRequest{
		Term:     9,
		LeaderID: "new-leader",
	})

	if node.GetState() != Follower {
		t.Fatalf("expected step down to Follower, got %s", node.GetState())
	}
	if node.CurrentTerm() != 9 {
		t.Fatalf("expected term 9, got %d", node.CurrentTerm())
	}
}

// ─── InstallSnapshot ─────────────────────────────────────────────────────────

func TestHandleInstallSnapshot_AppliesSnapshot(t *testing.T) {
	node, _, sm := newTestNode("node1", nil)

	resp := node.HandleInstallSnapshot(&InstallSnapshotRequest{
		Term:              2,
		LeaderID:          "leader1",
		LastIncludedIndex: 10,
		LastIncludedTerm:  2,
		Data:              []byte(`snapshot-data`),
	})

	if resp.Term != 2 {
		t.Fatalf("expected response term 2, got %d", resp.Term)
	}
	if node.commitIndex != 10 {
		t.Fatalf("expected commitIndex 10, got %d", node.commitIndex)
	}
	if node.lastApplied != 10 {
		t.Fatalf("expected lastApplied 10, got %d", node.lastApplied)
	}
	if string(sm.data) != "snapshot-data" {
		t.Fatalf("expected state machine restored from snapshot, got %q", sm.data)
	}
}

func TestHandleInstallSnapshot_RejectsStaleTerm(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.mu.Lock()
	node.currentTerm = 5
	node.mu.Unlock()

	resp := node.HandleInstallSnapshot(&InstallSnapshotRequest{
		Term:              3,
		LeaderID:          "old-leader",
		LastIncludedIndex: 10,
		LastIncludedTerm:  3,
		Data:              []byte("data"),
	})

	if resp.Term != 5 {
		t.Fatalf("expected response term 5 (current), got %d", resp.Term)
	}
	if node.commitIndex != 0 {
		t.Fatal("snapshot should not have been installed: stale term")
	}
}

func TestHandleInstallSnapshot_HigherTermCausesStepDown(t *testing.T) {
	node, _, _ := newTestNode("node1", nil)
	node.resetElectionTimer()
	node.mu.Lock()
	node.state = Leader
	node.currentTerm = 2
	node.mu.Unlock()

	node.HandleInstallSnapshot(&InstallSnapshotRequest{
		Term:              5,
		LeaderID:          "new-leader",
		LastIncludedIndex: 1,
		LastIncludedTerm:  5,
		Data:              []byte("data"),
	})

	if node.GetState() != Follower {
		t.Fatalf("expected step down to Follower, got %s", node.GetState())
	}
	if node.CurrentTerm() != 5 {
		t.Fatalf("expected term 5, got %d", node.CurrentTerm())
	}
}
