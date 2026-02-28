package raft

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// memStorage is an in-memory Storage implementation for testing.
type memStorage struct {
	mu          sync.RWMutex
	currentTerm uint64
	votedFor    string
	entries     []LogEntry // 1-indexed: entries[i] has Index i+1
	snapshot    *Snapshot
}

func newMemStorage() *memStorage { return &memStorage{} }

func (s *memStorage) GetCurrentTerm() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.currentTerm, nil
}

func (s *memStorage) SetCurrentTerm(term uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.currentTerm = term
	return nil
}

func (s *memStorage) GetVotedFor() (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.votedFor, nil
}

func (s *memStorage) SetVotedFor(nodeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.votedFor = nodeID
	return nil
}

func (s *memStorage) AppendEntries(entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, entries...)
	return nil
}

func (s *memStorage) GetEntry(index uint64) (*LogEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if index == 0 || index > uint64(len(s.entries)) {
		return nil, nil
	}
	e := s.entries[index-1]
	return &e, nil
}

func (s *memStorage) GetEntriesFrom(startIndex uint64) ([]LogEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if startIndex == 0 || startIndex > uint64(len(s.entries)) {
		return nil, nil
	}
	result := make([]LogEntry, uint64(len(s.entries))-startIndex+1)
	copy(result, s.entries[startIndex-1:])
	return result, nil
}

func (s *memStorage) GetLastIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return uint64(len(s.entries)), nil
}

func (s *memStorage) GetLastTerm() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.entries) == 0 {
		return 0, nil
	}
	return s.entries[len(s.entries)-1].Term, nil
}

func (s *memStorage) DeleteEntriesFrom(index uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index == 0 || index > uint64(len(s.entries)) {
		return nil
	}
	s.entries = s.entries[:index-1]
	return nil
}

func (s *memStorage) SaveSnapshot(snap Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot = &snap
	return nil
}

func (s *memStorage) LoadSnapshot() (*Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot, nil
}

func (s *memStorage) GetSnapshotLastIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snapshot == nil {
		return 0, nil
	}
	return s.snapshot.LastIncludedIndex, nil
}

func (s *memStorage) Close() error { return nil }

// memStateMachine is a simple in-memory StateMachine for testing.
type memStateMachine struct {
	mu       sync.Mutex
	commands [][]byte
	data     []byte
}

func (sm *memStateMachine) Apply(command []byte) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	cp := make([]byte, len(command))
	copy(cp, command)
	sm.commands = append(sm.commands, cp)
	return nil
}

func (sm *memStateMachine) Snapshot() ([]byte, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.data, nil
}

func (sm *memStateMachine) Restore(data []byte) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.data = data
	return nil
}

func (sm *memStateMachine) commandCount() int {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return len(sm.commands)
}

// mockTransport is a controllable Transport for testing.
type mockTransport struct {
	mu                  sync.Mutex
	requestVoteFunc     func(ctx context.Context, peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error)
	appendEntriesFunc   func(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error)
	installSnapshotFunc func(ctx context.Context, peerID string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error)
}

func (t *mockTransport) RequestVote(ctx context.Context, peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	t.mu.Lock()
	fn := t.requestVoteFunc
	t.mu.Unlock()
	if fn != nil {
		return fn(ctx, peerID, req)
	}
	return nil, fmt.Errorf("no RequestVote handler set")
}

func (t *mockTransport) AppendEntries(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	t.mu.Lock()
	fn := t.appendEntriesFunc
	t.mu.Unlock()
	if fn != nil {
		return fn(ctx, peerID, req)
	}
	return nil, fmt.Errorf("no AppendEntries handler set")
}

func (t *mockTransport) InstallSnapshot(ctx context.Context, peerID string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error) {
	t.mu.Lock()
	fn := t.installSnapshotFunc
	t.mu.Unlock()
	if fn != nil {
		return fn(ctx, peerID, req)
	}
	return nil, fmt.Errorf("no InstallSnapshot handler set")
}

// newTestNode creates a Raft node backed by in-memory storage.
// The node is NOT started (no goroutines), suitable for RPC handler tests.
func newTestNode(id string, peers map[string]string) (*Node, *memStorage, *memStateMachine) {
	storage := newMemStorage()
	sm := &memStateMachine{}

	cfg := Config{
		ID:                 id,
		Peers:              peers,
		Storage:            storage,
		StateMachine:       sm,
		ElectionTimeoutMin: 50 * time.Millisecond,
		ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval:  20 * time.Millisecond,
	}

	node, err := NewNode(cfg)
	if err != nil {
		panic(fmt.Sprintf("newTestNode: %v", err))
	}
	return node, storage, sm
}

// waitFor polls until cond returns true or the deadline passes.
func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}
