package raft

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
)

// electionLoop handles election timeouts and leader heartbeats
func (n *Node) electionLoop() {
	for {
		select {
		case <-n.stopCh:
			return

		case <-n.electionTimer.C:
			n.mu.Lock()
			if n.state != Leader {
				// Election timeout - start election
				n.mu.Unlock()
				n.startElection()
			} else {
				n.mu.Unlock()
			}

		case <-func() <-chan time.Time {
			n.mu.RLock()
			timer := n.heartbeatTimer
			n.mu.RUnlock()
			if timer == nil {
				return nil
			}
			return timer.C
		}():
			n.mu.RLock()
			isLeader := n.state == Leader
			n.mu.RUnlock()

			if isLeader {
				n.sendHeartbeats()
				n.mu.Lock()
				if n.heartbeatTimer != nil {
					n.heartbeatTimer.Reset(n.heartbeatInterval)
				}
				n.mu.Unlock()
			}
		}
	}
}

// startElection begins a new election
func (n *Node) startElection() {
	n.mu.Lock()
	n.becomeCandidate()

	// Capture state for this election
	term := n.currentTerm
	lastLogIndex := n.log.LastIndex()
	lastLogTerm := n.log.LastTerm()
	peers := make([]string, 0, len(n.peers))
	for peerID := range n.peers {
		peers = append(peers, peerID)
	}
	n.mu.Unlock()

	log.Debug().
		Str("node_id", n.id).
		Uint64("term", term).
		Int("peers", len(peers)).
		Msg("Starting election")

	// Count votes (start with vote for self)
	var votesReceived int32 = 1
	votesNeeded := (len(peers)+1)/2 + 1 // Majority

	if len(peers) == 0 {
		// Single node cluster - become leader immediately
		n.mu.Lock()
		if n.currentTerm == term && n.state == Candidate {
			n.becomeLeader()
		}
		n.mu.Unlock()
		return
	}

	// Request votes from all peers in parallel
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), n.electionTimeoutMax)
	defer cancel()

	for _, peerID := range peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()

			req := &RequestVoteRequest{
				Term:         term,
				CandidateID:  n.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			resp, err := n.transport.RequestVote(ctx, peer, req)
			if err != nil {
				log.Debug().
					Str("peer", peer).
					Err(err).
					Msg("RequestVote failed")
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			// Check if we're still in the same election
			if n.currentTerm != term || n.state != Candidate {
				return
			}

			// Step down if we see a higher term
			if resp.Term > n.currentTerm {
				n.becomeFollower(resp.Term)
				return
			}

			if resp.VoteGranted {
				votes := atomic.AddInt32(&votesReceived, 1)
				log.Debug().
					Str("peer", peer).
					Int32("votes", votes).
					Int("needed", votesNeeded).
					Msg("Vote granted")

				if int(votes) >= votesNeeded && n.state == Candidate {
					n.becomeLeader()
					cancel() // Cancel remaining requests
				}
			}
		}(peerID)
	}

	// Wait for all vote requests to complete (or timeout/election won)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	case <-n.stopCh:
	}
}

// sendHeartbeats sends AppendEntries RPCs to all peers (as heartbeat or replication)
func (n *Node) sendHeartbeats() {
	n.mu.RLock()
	if n.state != Leader {
		n.mu.RUnlock()
		return
	}

	term := n.currentTerm
	commitIndex := n.commitIndex
	peers := make([]string, 0, len(n.peers))
	for peerID := range n.peers {
		peers = append(peers, peerID)
	}
	n.mu.RUnlock()

	for _, peerID := range peers {
		go n.sendAppendEntries(peerID, term, commitIndex)
	}
}

// sendAppendEntries sends an AppendEntries RPC to a single peer
func (n *Node) sendAppendEntries(peerID string, term uint64, leaderCommit uint64) {
	n.mu.RLock()
	if n.state != Leader || n.currentTerm != term {
		n.mu.RUnlock()
		return
	}

	nextIndex := n.nextIndex[peerID]
	prevLogIndex := nextIndex - 1
	prevLogTerm := n.log.GetTerm(prevLogIndex)

	// Get entries to send
	entries, err := n.log.GetEntriesFrom(nextIndex)
	if err != nil {
		n.mu.RUnlock()
		log.Error().Err(err).Str("peer", peerID).Msg("Failed to get log entries")
		return
	}
	n.mu.RUnlock()

	req := &AppendEntriesRequest{
		Term:         term,
		LeaderID:     n.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: leaderCommit,
	}

	ctx, cancel := context.WithTimeout(context.Background(), n.heartbeatInterval*2)
	defer cancel()

	resp, err := n.transport.AppendEntries(ctx, peerID, req)
	if err != nil {
		log.Debug().Err(err).Str("peer", peerID).Msg("AppendEntries failed")
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// Check we're still leader with same term
	if n.state != Leader || n.currentTerm != term {
		return
	}

	// Step down if we see a higher term
	if resp.Term > n.currentTerm {
		n.becomeFollower(resp.Term)
		return
	}

	if resp.Success {
		// Update nextIndex and matchIndex
		if len(entries) > 0 {
			lastEntry := entries[len(entries)-1]
			n.nextIndex[peerID] = lastEntry.Index + 1
			n.matchIndex[peerID] = lastEntry.Index

			// Try to advance commit index
			n.maybeAdvanceCommitIndex()
		}
	} else {
		// Decrement nextIndex and retry (log inconsistency)
		if n.nextIndex[peerID] > 1 {
			// Use ConflictIndex hint if provided
			if resp.ConflictIndex > 0 {
				n.nextIndex[peerID] = resp.ConflictIndex
			} else {
				n.nextIndex[peerID]--
			}
		}

		// Retry immediately
		go n.sendAppendEntries(peerID, term, leaderCommit)
	}
}

// maybeAdvanceCommitIndex checks if we can advance the commit index
// Called when matchIndex changes
func (n *Node) maybeAdvanceCommitIndex() {
	// Find the highest index replicated to a majority
	for idx := n.log.LastIndex(); idx > n.commitIndex; idx-- {
		// Count replicas (including self)
		count := 1
		for _, matchIdx := range n.matchIndex {
			if matchIdx >= idx {
				count++
			}
		}

		// Check if majority and entry is from current term
		if count > (len(n.peers)+1)/2 {
			// Only commit entries from current term (Raft safety)
			entry, _ := n.log.GetEntry(idx)
			if entry != nil && entry.Term == n.currentTerm {
				n.commitIndex = idx
				n.triggerApply()

				log.Debug().
					Uint64("commit_index", n.commitIndex).
					Msg("Advanced commit index")
				break
			}
		}
	}
}

// replicateToAll sends log entries to all peers
func (n *Node) replicateToAll() {
	n.mu.RLock()
	if n.state != Leader {
		n.mu.RUnlock()
		return
	}

	term := n.currentTerm
	commitIndex := n.commitIndex
	peers := make([]string, 0, len(n.peers))
	for peerID := range n.peers {
		peers = append(peers, peerID)
	}
	n.mu.RUnlock()

	for _, peerID := range peers {
		go n.sendAppendEntries(peerID, term, commitIndex)
	}
}

// applyLoop applies committed entries to the state machine
func (n *Node) applyLoop() {
	for {
		select {
		case <-n.stopCh:
			return

		case <-n.applyCh:
			n.applyCommittedEntries()
		}
	}
}

// applyCommittedEntries applies all committed but not yet applied entries
func (n *Node) applyCommittedEntries() {
	for {
		n.mu.Lock()
		if n.lastApplied >= n.commitIndex {
			n.mu.Unlock()
			return
		}

		nextIndex := n.lastApplied + 1
		entry, err := n.log.GetEntry(nextIndex)
		if err != nil || entry == nil {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()

		// Apply to state machine
		if err := n.stateMachine.Apply(entry.Command); err != nil {
			log.Error().
				Err(err).
				Uint64("index", entry.Index).
				Msg("Failed to apply entry to state machine")
		}

		n.mu.Lock()
		n.lastApplied = entry.Index

		// Notify pending proposal if any
		n.pendingMu.Lock()
		if ch, exists := n.pendingProposals[entry.Index]; exists {
			ch <- nil
			close(ch)
			delete(n.pendingProposals, entry.Index)
		}
		n.pendingMu.Unlock()
		n.mu.Unlock()

		log.Debug().
			Uint64("index", entry.Index).
			Uint64("term", entry.Term).
			Msg("Applied entry to state machine")
	}
}
