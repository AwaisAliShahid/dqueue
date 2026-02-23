package raft

import (
	"sync"
)

// LogEntry represents a single entry in the Raft log
type LogEntry struct {
	// Index is the position in the log (1-indexed)
	Index uint64 `json:"index"`

	// Term is the leader's term when entry was created
	Term uint64 `json:"term"`

	// Command is the state machine command (serialized)
	Command []byte `json:"command"`
}

// Log manages the Raft log entries
// The log is 1-indexed (index 0 is a sentinel)
type Log struct {
	mu      sync.RWMutex
	storage Storage

	// Cached values for performance
	lastIndex uint64
	lastTerm  uint64

	// In-memory cache of recent entries (optional optimization)
	// For simplicity, we read from storage each time
}

// NewLog creates a new log backed by the given storage
func NewLog(storage Storage) *Log {
	l := &Log{
		storage: storage,
	}

	// Initialize cached values from storage
	l.lastIndex, _ = storage.GetLastIndex()
	l.lastTerm, _ = storage.GetLastTerm()

	return l
}

// LastIndex returns the index of the last log entry
func (l *Log) LastIndex() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.lastIndex
}

// LastTerm returns the term of the last log entry
func (l *Log) LastTerm() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.lastTerm
}

// GetEntry returns the log entry at the given index
func (l *Log) GetEntry(index uint64) (*LogEntry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if index == 0 || index > l.lastIndex {
		return nil, nil
	}

	return l.storage.GetEntry(index)
}

// GetTerm returns the term of the entry at the given index
// Returns 0 if index is 0 or beyond the log
func (l *Log) GetTerm(index uint64) uint64 {
	if index == 0 {
		return 0
	}

	l.mu.RLock()
	defer l.mu.RUnlock()

	if index > l.lastIndex {
		return 0
	}

	entry, err := l.storage.GetEntry(index)
	if err != nil || entry == nil {
		return 0
	}

	return entry.Term
}

// GetEntriesFrom returns all entries starting from the given index
func (l *Log) GetEntriesFrom(startIndex uint64) ([]LogEntry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if startIndex > l.lastIndex {
		return nil, nil
	}

	return l.storage.GetEntriesFrom(startIndex)
}

// Append adds entries to the log
func (l *Log) Append(entries ...LogEntry) error {
	if len(entries) == 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if err := l.storage.AppendEntries(entries); err != nil {
		return err
	}

	// Update cached values
	lastEntry := entries[len(entries)-1]
	l.lastIndex = lastEntry.Index
	l.lastTerm = lastEntry.Term

	return nil
}

// DeleteFrom deletes all entries from the given index onwards
// Used when we need to truncate the log due to conflicts
func (l *Log) DeleteFrom(index uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if index > l.lastIndex {
		return nil
	}

	if err := l.storage.DeleteEntriesFrom(index); err != nil {
		return err
	}

	// Update cached values
	if index == 1 {
		l.lastIndex = 0
		l.lastTerm = 0
	} else {
		l.lastIndex = index - 1
		entry, _ := l.storage.GetEntry(l.lastIndex)
		if entry != nil {
			l.lastTerm = entry.Term
		}
	}

	return nil
}

// MatchTerm checks if the log contains an entry at the given index with the given term
func (l *Log) MatchTerm(index, term uint64) bool {
	if index == 0 {
		return term == 0
	}

	l.mu.RLock()
	defer l.mu.RUnlock()

	if index > l.lastIndex {
		return false
	}

	entry, err := l.storage.GetEntry(index)
	if err != nil || entry == nil {
		return false
	}

	return entry.Term == term
}

// FindConflict finds the first index where the log conflicts with the given entries
// Returns 0 if there is no conflict
func (l *Log) FindConflict(entries []LogEntry) uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	for _, entry := range entries {
		if entry.Index > l.lastIndex {
			return 0 // No conflict, entries are new
		}

		existing, err := l.storage.GetEntry(entry.Index)
		if err != nil || existing == nil {
			return entry.Index
		}

		if existing.Term != entry.Term {
			return entry.Index // Conflict found
		}
	}

	return 0
}

// AppendIfNotConflicting appends entries to the log, handling conflicts
// Returns the index of the last new entry (or existing entry if no new entries)
func (l *Log) AppendIfNotConflicting(prevIndex, prevTerm uint64, entries []LogEntry) (uint64, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Check if we have the previous entry
	if prevIndex > 0 {
		if prevIndex > l.lastIndex {
			return 0, false, nil // We don't have the previous entry
		}

		entry, err := l.storage.GetEntry(prevIndex)
		if err != nil {
			return 0, false, err
		}
		if entry == nil || entry.Term != prevTerm {
			return 0, false, nil // Term doesn't match
		}
	}

	if len(entries) == 0 {
		return l.lastIndex, true, nil
	}

	// Find where to start appending
	var toAppend []LogEntry
	for i, entry := range entries {
		if entry.Index > l.lastIndex {
			// All remaining entries are new
			toAppend = entries[i:]
			break
		}

		existing, err := l.storage.GetEntry(entry.Index)
		if err != nil {
			return 0, false, err
		}

		if existing == nil || existing.Term != entry.Term {
			// Conflict - delete conflicting entries and append from here
			if err := l.storage.DeleteEntriesFrom(entry.Index); err != nil {
				return 0, false, err
			}
			toAppend = entries[i:]
			break
		}
		// Entry already exists and matches, skip
	}

	if len(toAppend) > 0 {
		if err := l.storage.AppendEntries(toAppend); err != nil {
			return 0, false, err
		}

		lastEntry := toAppend[len(toAppend)-1]
		l.lastIndex = lastEntry.Index
		l.lastTerm = lastEntry.Term
	}

	return l.lastIndex, true, nil
}

// IsMoreUpToDate returns true if (lastIndex, lastTerm) is at least as up-to-date as this log
// Used for voting: a candidate's log must be at least as up-to-date as the voter's log
func (l *Log) IsMoreUpToDate(lastIndex, lastTerm uint64) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()

	// Compare terms first
	if lastTerm != l.lastTerm {
		return lastTerm > l.lastTerm
	}

	// Same term, compare index
	return lastIndex >= l.lastIndex
}
