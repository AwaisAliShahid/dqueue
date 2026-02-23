package raft

import (
	"github.com/rs/zerolog/log"
)

// RequestVoteRequest is the RPC request for leader election
type RequestVoteRequest struct {
	// Term is the candidate's term
	Term uint64 `json:"term"`

	// CandidateID is the candidate requesting the vote
	CandidateID string `json:"candidate_id"`

	// LastLogIndex is the index of candidate's last log entry
	LastLogIndex uint64 `json:"last_log_index"`

	// LastLogTerm is the term of candidate's last log entry
	LastLogTerm uint64 `json:"last_log_term"`
}

// RequestVoteResponse is the RPC response for leader election
type RequestVoteResponse struct {
	// Term is the current term, for candidate to update itself
	Term uint64 `json:"term"`

	// VoteGranted is true if the candidate received the vote
	VoteGranted bool `json:"vote_granted"`
}

// AppendEntriesRequest is the RPC request for log replication and heartbeats
type AppendEntriesRequest struct {
	// Term is the leader's term
	Term uint64 `json:"term"`

	// LeaderID is so followers can redirect clients
	LeaderID string `json:"leader_id"`

	// PrevLogIndex is the index of log entry immediately preceding new ones
	PrevLogIndex uint64 `json:"prev_log_index"`

	// PrevLogTerm is the term of prevLogIndex entry
	PrevLogTerm uint64 `json:"prev_log_term"`

	// Entries are the log entries to store (empty for heartbeat)
	Entries []LogEntry `json:"entries"`

	// LeaderCommit is the leader's commitIndex
	LeaderCommit uint64 `json:"leader_commit"`
}

// AppendEntriesResponse is the RPC response for log replication
type AppendEntriesResponse struct {
	// Term is the current term, for leader to update itself
	Term uint64 `json:"term"`

	// Success is true if follower contained entry matching prevLogIndex and prevLogTerm
	Success bool `json:"success"`

	// ConflictIndex is a hint for the leader to adjust nextIndex on failure
	// (optimization to avoid decrementing one by one)
	ConflictIndex uint64 `json:"conflict_index,omitempty"`

	// ConflictTerm is the term of the conflicting entry (if any)
	ConflictTerm uint64 `json:"conflict_term,omitempty"`
}

// InstallSnapshotRequest is the RPC request for sending a snapshot
type InstallSnapshotRequest struct {
	// Term is the leader's term
	Term uint64 `json:"term"`

	// LeaderID is so followers can redirect clients
	LeaderID string `json:"leader_id"`

	// LastIncludedIndex is the snapshot replaces all entries up through and including this index
	LastIncludedIndex uint64 `json:"last_included_index"`

	// LastIncludedTerm is the term of lastIncludedIndex
	LastIncludedTerm uint64 `json:"last_included_term"`

	// Data is the raw snapshot bytes
	Data []byte `json:"data"`
}

// InstallSnapshotResponse is the RPC response for installing a snapshot
type InstallSnapshotResponse struct {
	// Term is the current term, for leader to update itself
	Term uint64 `json:"term"`
}

// --- RPC Handlers (called by transport layer) ---

// HandleRequestVote processes a RequestVote RPC from a candidate
func (n *Node) HandleRequestVote(req *RequestVoteRequest) *RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &RequestVoteResponse{
		Term:        n.currentTerm,
		VoteGranted: false,
	}

	// Reply false if term < currentTerm (§5.1)
	if req.Term < n.currentTerm {
		log.Debug().
			Str("candidate", req.CandidateID).
			Uint64("req_term", req.Term).
			Uint64("current_term", n.currentTerm).
			Msg("RequestVote rejected: stale term")
		return resp
	}

	// If RPC request contains term > currentTerm, update currentTerm and become follower (§5.1)
	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term)
	}

	resp.Term = n.currentTerm

	// If votedFor is null or candidateId, and candidate's log is at least as up-to-date
	// as receiver's log, grant vote (§5.2, §5.4)
	canVote := n.votedFor == "" || n.votedFor == req.CandidateID
	logUpToDate := n.log.IsMoreUpToDate(req.LastLogIndex, req.LastLogTerm)

	if canVote && logUpToDate {
		n.votedFor = req.CandidateID
		n.storage.SetVotedFor(req.CandidateID)
		resp.VoteGranted = true

		// Reset election timer when granting vote
		n.resetElectionTimer()

		log.Debug().
			Str("candidate", req.CandidateID).
			Uint64("term", req.Term).
			Msg("Vote granted")
	} else {
		log.Debug().
			Str("candidate", req.CandidateID).
			Uint64("term", req.Term).
			Bool("can_vote", canVote).
			Bool("log_up_to_date", logUpToDate).
			Msg("Vote denied")
	}

	return resp
}

// HandleAppendEntries processes an AppendEntries RPC from the leader
func (n *Node) HandleAppendEntries(req *AppendEntriesRequest) *AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &AppendEntriesResponse{
		Term:    n.currentTerm,
		Success: false,
	}

	// Reply false if term < currentTerm (§5.1)
	if req.Term < n.currentTerm {
		log.Debug().
			Str("leader", req.LeaderID).
			Uint64("req_term", req.Term).
			Uint64("current_term", n.currentTerm).
			Msg("AppendEntries rejected: stale term")
		return resp
	}

	// If RPC request contains term >= currentTerm, recognize leader and become/stay follower
	if req.Term > n.currentTerm || n.state == Candidate {
		n.becomeFollower(req.Term)
	}

	// Reset election timer (we heard from a valid leader)
	n.resetElectionTimer()

	resp.Term = n.currentTerm

	// Reply false if log doesn't contain an entry at prevLogIndex whose term matches prevLogTerm (§5.3)
	if req.PrevLogIndex > 0 {
		if req.PrevLogIndex > n.log.LastIndex() {
			// We don't have the previous entry
			resp.ConflictIndex = n.log.LastIndex() + 1
			log.Debug().
				Uint64("prev_log_index", req.PrevLogIndex).
				Uint64("last_index", n.log.LastIndex()).
				Msg("AppendEntries rejected: missing previous entry")
			return resp
		}

		prevEntry, _ := n.log.GetEntry(req.PrevLogIndex)
		if prevEntry == nil || prevEntry.Term != req.PrevLogTerm {
			// Term mismatch - find first entry of conflicting term
			conflictTerm := uint64(0)
			if prevEntry != nil {
				conflictTerm = prevEntry.Term
			}
			resp.ConflictTerm = conflictTerm

			// Find first index of the conflicting term
			for idx := req.PrevLogIndex; idx >= 1; idx-- {
				entry, _ := n.log.GetEntry(idx)
				if entry == nil || entry.Term != conflictTerm {
					resp.ConflictIndex = idx + 1
					break
				}
				if idx == 1 {
					resp.ConflictIndex = 1
				}
			}

			log.Debug().
				Uint64("prev_log_index", req.PrevLogIndex).
				Uint64("prev_log_term", req.PrevLogTerm).
				Uint64("conflict_index", resp.ConflictIndex).
				Msg("AppendEntries rejected: term mismatch")
			return resp
		}
	}

	// Append any new entries not already in the log (§5.3)
	if len(req.Entries) > 0 {
		_, ok, err := n.log.AppendIfNotConflicting(req.PrevLogIndex, req.PrevLogTerm, req.Entries)
		if err != nil {
			log.Error().Err(err).Msg("Failed to append entries")
			return resp
		}
		if !ok {
			return resp
		}

		log.Debug().
			Int("entries", len(req.Entries)).
			Uint64("last_index", n.log.LastIndex()).
			Msg("Appended entries")
	}

	// If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
	if req.LeaderCommit > n.commitIndex {
		lastNewIndex := n.log.LastIndex()
		if req.LeaderCommit < lastNewIndex {
			n.commitIndex = req.LeaderCommit
		} else {
			n.commitIndex = lastNewIndex
		}

		// Trigger apply loop
		n.triggerApply()

		log.Debug().
			Uint64("commit_index", n.commitIndex).
			Msg("Updated commit index")
	}

	resp.Success = true
	return resp
}

// HandleInstallSnapshot processes an InstallSnapshot RPC from the leader
func (n *Node) HandleInstallSnapshot(req *InstallSnapshotRequest) *InstallSnapshotResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &InstallSnapshotResponse{
		Term: n.currentTerm,
	}

	// Reply immediately if term < currentTerm
	if req.Term < n.currentTerm {
		return resp
	}

	// If term > currentTerm, become follower
	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term)
	}

	// Reset election timer
	n.resetElectionTimer()

	resp.Term = n.currentTerm

	// If existing log entry has same index and term as snapshot's last included entry,
	// retain log entries following it and return
	if entry, _ := n.log.GetEntry(req.LastIncludedIndex); entry != nil && entry.Term == req.LastIncludedTerm {
		log.Debug().
			Uint64("last_included_index", req.LastIncludedIndex).
			Msg("Snapshot already applied, keeping existing log")
		return resp
	}

	// Discard the entire log
	n.log.DeleteFrom(1)

	// Save snapshot
	snapshot := Snapshot{
		LastIncludedIndex: req.LastIncludedIndex,
		LastIncludedTerm:  req.LastIncludedTerm,
		Data:              req.Data,
	}

	if err := n.storage.SaveSnapshot(snapshot); err != nil {
		log.Error().Err(err).Msg("Failed to save snapshot")
		return resp
	}

	// Reset state machine using snapshot contents
	if err := n.stateMachine.Restore(req.Data); err != nil {
		log.Error().Err(err).Msg("Failed to restore state machine from snapshot")
		return resp
	}

	// Update indices
	n.lastApplied = req.LastIncludedIndex
	n.commitIndex = req.LastIncludedIndex

	log.Info().
		Uint64("last_included_index", req.LastIncludedIndex).
		Uint64("last_included_term", req.LastIncludedTerm).
		Msg("Installed snapshot")

	return resp
}
