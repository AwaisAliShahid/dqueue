// Package raft implements the Raft consensus algorithm.
//
// This is a from-scratch implementation covering:
// - Leader election (RequestVote RPC)
// - Log replication (AppendEntries RPC)
// - Commit index management
// - Persistence (currentTerm, votedFor, log)
// - Snapshots and log compaction
//
// Non-goals (deferred for simplicity):
// - Joint consensus for membership changes
// - Pre-vote optimization
// - Linearizable reads (read-index)
// - Dynamic cluster reconfiguration
//
// See docs/raft.md for design rationale and simplifications.
package raft

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
)

// State represents the current state of a Raft node
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "FOLLOWER"
	case Candidate:
		return "CANDIDATE"
	case Leader:
		return "LEADER"
	default:
		return "UNKNOWN"
	}
}

// Config holds the configuration for a Raft node
type Config struct {
	// ID is the unique identifier for this node
	ID string

	// Peers is a map of peer ID to gRPC address
	Peers map[string]string

	// Storage is the persistent storage backend
	Storage Storage

	// StateMachine is the application state machine that commands are applied to
	StateMachine StateMachine

	// Bootstrap indicates whether this is a new cluster
	Bootstrap bool

	// ElectionTimeout range (randomized per election)
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration

	// HeartbeatInterval is how often the leader sends heartbeats
	HeartbeatInterval time.Duration
}

// DefaultConfig returns config with sensible defaults
func DefaultConfig() Config {
	return Config{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
	}
}

// Storage is the interface for persistent storage
type Storage interface {
	// Persistent state
	GetCurrentTerm() (uint64, error)
	SetCurrentTerm(term uint64) error
	GetVotedFor() (string, error)
	SetVotedFor(nodeID string) error

	// Log operations
	AppendEntries(entries []LogEntry) error
	GetEntry(index uint64) (*LogEntry, error)
	GetEntriesFrom(startIndex uint64) ([]LogEntry, error)
	GetLastIndex() (uint64, error)
	GetLastTerm() (uint64, error)
	DeleteEntriesFrom(index uint64) error

	// Snapshot operations
	SaveSnapshot(snapshot Snapshot) error
	LoadSnapshot() (*Snapshot, error)
	GetSnapshotLastIndex() (uint64, error)

	// Close the storage
	Close() error
}

// StateMachine is the interface for the application state machine
type StateMachine interface {
	// Apply applies a committed command to the state machine
	Apply(command []byte) error

	// Snapshot returns a serialized snapshot of the state machine
	Snapshot() ([]byte, error)

	// Restore restores the state machine from a snapshot
	Restore(snapshot []byte) error
}

// Transport is the interface for RPC communication
type Transport interface {
	// RequestVote sends a RequestVote RPC to a peer
	RequestVote(ctx context.Context, peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error)

	// AppendEntries sends an AppendEntries RPC to a peer
	AppendEntries(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error)

	// InstallSnapshot sends a snapshot to a peer
	InstallSnapshot(ctx context.Context, peerID string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error)
}

// Errors
var (
	ErrNotLeader     = errors.New("not the leader")
	ErrShuttingDown  = errors.New("node is shutting down")
	ErrTimeout       = errors.New("operation timed out")
)

// Node represents a Raft node
type Node struct {
	mu sync.RWMutex

	// Configuration
	id    string
	peers map[string]string // peerID -> address

	// Persistent state (saved to storage before responding to RPCs)
	currentTerm uint64
	votedFor    string

	// Volatile state
	state       State
	commitIndex uint64
	lastApplied uint64

	// Leader state (reinitialized after election)
	nextIndex  map[string]uint64 // For each peer: next log index to send
	matchIndex map[string]uint64 // For each peer: highest log index known to be replicated

	// Components
	storage      Storage
	stateMachine StateMachine
	transport    Transport
	log          *Log

	// Channels
	applyCh       chan struct{}  // Signals new committed entries to apply
	stopCh        chan struct{}  // Signals shutdown
	leaderCh      chan bool      // Notifies when leadership changes
	commitIndexCh chan uint64    // Receives new commit indexes

	// Timers
	electionTimer  *time.Timer
	heartbeatTimer *time.Timer

	// Configuration
	electionTimeoutMin time.Duration
	electionTimeoutMax time.Duration
	heartbeatInterval  time.Duration

	// Pending proposals waiting for commit
	pendingMu       sync.Mutex
	pendingProposals map[uint64]chan error // index -> result channel

	// Running state
	started bool
}

// NewNode creates a new Raft node
func NewNode(cfg Config) (*Node, error) {
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = 300 * time.Millisecond
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 50 * time.Millisecond
	}

	node := &Node{
		id:                 cfg.ID,
		peers:              cfg.Peers,
		storage:            cfg.Storage,
		stateMachine:       cfg.StateMachine,
		state:              Follower,
		nextIndex:          make(map[string]uint64),
		matchIndex:         make(map[string]uint64),
		applyCh:            make(chan struct{}, 1),
		stopCh:             make(chan struct{}),
		leaderCh:           make(chan bool, 1),
		commitIndexCh:      make(chan uint64, 100),
		electionTimeoutMin: cfg.ElectionTimeoutMin,
		electionTimeoutMax: cfg.ElectionTimeoutMax,
		heartbeatInterval:  cfg.HeartbeatInterval,
		pendingProposals:   make(map[uint64]chan error),
	}

	// Initialize log
	node.log = NewLog(cfg.Storage)

	// Restore persistent state
	if err := node.restorePersistentState(); err != nil {
		return nil, err
	}

	// Restore from snapshot if available
	if err := node.restoreFromSnapshot(); err != nil {
		log.Warn().Err(err).Msg("Failed to restore from snapshot")
	}

	return node, nil
}

// restorePersistentState loads persistent state from storage
func (n *Node) restorePersistentState() error {
	term, err := n.storage.GetCurrentTerm()
	if err != nil {
		return err
	}
	n.currentTerm = term

	votedFor, err := n.storage.GetVotedFor()
	if err != nil {
		return err
	}
	n.votedFor = votedFor

	return nil
}

// restoreFromSnapshot loads and applies the latest snapshot
func (n *Node) restoreFromSnapshot() error {
	snapshot, err := n.storage.LoadSnapshot()
	if err != nil || snapshot == nil {
		return err
	}

	if err := n.stateMachine.Restore(snapshot.Data); err != nil {
		return err
	}

	n.lastApplied = snapshot.LastIncludedIndex
	n.commitIndex = snapshot.LastIncludedIndex

	log.Info().
		Uint64("last_index", snapshot.LastIncludedIndex).
		Uint64("last_term", snapshot.LastIncludedTerm).
		Msg("Restored from snapshot")

	return nil
}

// SetTransport sets the transport layer (called after node creation)
func (n *Node) SetTransport(transport Transport) {
	n.transport = transport
}

// Start begins the Raft node's operation
func (n *Node) Start() {
	n.mu.Lock()
	if n.started {
		n.mu.Unlock()
		return
	}
	n.started = true
	n.mu.Unlock()

	// Start as follower with randomized election timeout
	n.resetElectionTimer()

	// Start background goroutines
	go n.electionLoop()
	go n.applyLoop()

	log.Info().
		Str("node_id", n.id).
		Int("peers", len(n.peers)).
		Msg("Raft node started")
}

// Stop gracefully stops the Raft node
func (n *Node) Stop() {
	n.mu.Lock()
	if !n.started {
		n.mu.Unlock()
		return
	}
	n.started = false
	n.mu.Unlock()

	close(n.stopCh)

	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}
	if n.heartbeatTimer != nil {
		n.heartbeatTimer.Stop()
	}

	log.Info().Str("node_id", n.id).Msg("Raft node stopped")
}

// --- Public API ---

// Propose submits a command to be replicated and applied
// Returns when the command is committed (or error)
func (n *Node) Propose(ctx context.Context, command []byte) error {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return ErrNotLeader
	}

	// Create log entry
	entry := LogEntry{
		Term:    n.currentTerm,
		Index:   n.log.LastIndex() + 1,
		Command: command,
	}

	// Append to our log
	if err := n.log.Append(entry); err != nil {
		n.mu.Unlock()
		return err
	}

	// Create channel for result
	resultCh := make(chan error, 1)
	n.pendingMu.Lock()
	n.pendingProposals[entry.Index] = resultCh
	n.pendingMu.Unlock()

	// Single-node cluster: commit immediately (no peers to replicate to)
	if len(n.peers) == 0 {
		n.commitIndex = entry.Index
		n.mu.Unlock()
		n.triggerApply()
	} else {
		n.mu.Unlock()
		// Trigger immediate replication to peers
		go n.replicateToAll()
	}

	// Wait for commit or timeout
	select {
	case err := <-resultCh:
		return err
	case <-ctx.Done():
		// Clean up pending proposal
		n.pendingMu.Lock()
		delete(n.pendingProposals, entry.Index)
		n.pendingMu.Unlock()
		return ctx.Err()
	case <-n.stopCh:
		return ErrShuttingDown
	}
}

// IsLeader returns true if this node is the current leader
func (n *Node) IsLeader() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state == Leader
}

// LeaderID returns the ID of the current leader (empty if unknown)
func (n *Node) LeaderID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if n.state == Leader {
		return n.id
	}
	// In a full implementation, we'd track the leader from AppendEntries
	return ""
}

// State returns the current state of the node
func (n *Node) GetState() State {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

// CurrentTerm returns the current term
func (n *Node) CurrentTerm() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.currentTerm
}

// LeaderCh returns a channel that receives leadership changes
func (n *Node) LeaderCh() <-chan bool {
	return n.leaderCh
}

// --- Internal Methods ---

// resetElectionTimer resets the election timer with a randomized timeout
func (n *Node) resetElectionTimer() {
	timeout := n.randomElectionTimeout()

	if n.electionTimer == nil {
		n.electionTimer = time.NewTimer(timeout)
	} else {
		if !n.electionTimer.Stop() {
			select {
			case <-n.electionTimer.C:
			default:
			}
		}
		n.electionTimer.Reset(timeout)
	}
}

// randomElectionTimeout returns a random duration between min and max
func (n *Node) randomElectionTimeout() time.Duration {
	diff := n.electionTimeoutMax - n.electionTimeoutMin
	return n.electionTimeoutMin + time.Duration(rand.Int63n(int64(diff)))
}

// becomeFollower transitions to follower state
func (n *Node) becomeFollower(term uint64) {
	prevState := n.state
	n.state = Follower
	n.currentTerm = term
	n.votedFor = ""

	// Persist
	n.storage.SetCurrentTerm(term)
	n.storage.SetVotedFor("")

	if prevState == Leader {
		// Notify leadership change
		select {
		case n.leaderCh <- false:
		default:
		}
	}

	n.resetElectionTimer()

	log.Debug().
		Str("node_id", n.id).
		Uint64("term", term).
		Str("prev_state", prevState.String()).
		Msg("Became follower")
}

// becomeCandidate transitions to candidate state and starts election
func (n *Node) becomeCandidate() {
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id

	// Persist
	n.storage.SetCurrentTerm(n.currentTerm)
	n.storage.SetVotedFor(n.id)

	n.resetElectionTimer()

	log.Debug().
		Str("node_id", n.id).
		Uint64("term", n.currentTerm).
		Msg("Became candidate, starting election")
}

// becomeLeader transitions to leader state
func (n *Node) becomeLeader() {
	n.state = Leader

	// Initialize leader state
	lastIndex := n.log.LastIndex()
	for peerID := range n.peers {
		n.nextIndex[peerID] = lastIndex + 1
		n.matchIndex[peerID] = 0
	}

	// Stop election timer, start heartbeat timer
	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}
	n.heartbeatTimer = time.NewTimer(0) // Immediate first heartbeat

	// Notify leadership change
	select {
	case n.leaderCh <- true:
	default:
	}

	log.Info().
		Str("node_id", n.id).
		Uint64("term", n.currentTerm).
		Msg("Became leader")
}

// ConnectToPeers establishes connections to peer nodes
func (n *Node) ConnectToPeers() error {
	// This is handled by the transport layer
	// The gRPC transport will establish connections lazily
	return nil
}

// triggerApply signals the apply loop that there may be new entries to apply
func (n *Node) triggerApply() {
	select {
	case n.applyCh <- struct{}{}:
	default:
	}
}

// GetID returns the node's ID
func (n *Node) GetID() string {
	return n.id
}

// GetPeers returns the peer configuration
func (n *Node) GetPeers() map[string]string {
	n.mu.RLock()
	defer n.mu.RUnlock()

	peers := make(map[string]string)
	for k, v := range n.peers {
		peers[k] = v
	}
	return peers
}

// Stats returns current node statistics
type NodeStats struct {
	ID          string `json:"id"`
	State       string `json:"state"`
	Term        uint64 `json:"term"`
	CommitIndex uint64 `json:"commit_index"`
	LastApplied uint64 `json:"last_applied"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

func (n *Node) Stats() NodeStats {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return NodeStats{
		ID:          n.id,
		State:       n.state.String(),
		Term:        n.currentTerm,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		LastLogIndex: n.log.LastIndex(),
		LastLogTerm:  n.log.LastTerm(),
	}
}

// Snapshot represents a point-in-time snapshot of the state machine
type Snapshot struct {
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	Data              []byte `json:"data"`
}

// MarshalJSON implements json.Marshaler for NodeStats
func (s NodeStats) MarshalJSON() ([]byte, error) {
	type Alias NodeStats
	return json.Marshal(struct {
		Alias
	}{
		Alias: (Alias)(s),
	})
}
