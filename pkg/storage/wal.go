// Package storage provides durable storage for the Raft log.
//
// This is a unified storage layer - the Raft log IS the WAL.
// There is no separate WAL for queue events; queue state is derived
// by applying committed Raft log entries (event sourcing pattern).
//
// Entry format on disk: [length:4][crc32:4][data:length]
// Each segment file contains multiple entries.
package storage

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/AwaisAliShahid/dqueue/pkg/raft"
	"github.com/rs/zerolog/log"
)

const (
	// File names
	metaFileName     = "meta.json"
	logFileName      = "raft.log"
	snapshotFileName = "snapshot.json"

	// Entry header size: 4 bytes length + 4 bytes CRC
	entryHeaderSize = 8
)

// WAL implements the raft.Storage interface
// It provides persistent storage for Raft state and log entries
type WAL struct {
	mu      sync.RWMutex
	dataDir string

	// Persistent state
	currentTerm uint64
	votedFor    string

	// Log entries (in-memory cache backed by disk)
	entries    []raft.LogEntry
	startIndex uint64 // First index in entries (after snapshot)

	// Snapshot state
	snapshotLastIndex uint64
	snapshotLastTerm  uint64

	// File handles
	logFile *os.File
}

// persistentMeta holds metadata that's persisted to disk
type persistentMeta struct {
	CurrentTerm       uint64 `json:"current_term"`
	VotedFor          string `json:"voted_for"`
	SnapshotLastIndex uint64 `json:"snapshot_last_index"`
	SnapshotLastTerm  uint64 `json:"snapshot_last_term"`
}

// NewWAL creates a new WAL storage instance
func NewWAL(dataDir string) (*WAL, error) {
	// Create directory if it doesn't exist
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, err
	}

	w := &WAL{
		dataDir:    dataDir,
		entries:    make([]raft.LogEntry, 0),
		startIndex: 1,
	}

	// Load existing state if any
	if err := w.loadMeta(); err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	// Open log file
	logPath := filepath.Join(dataDir, logFileName)
	f, err := os.OpenFile(logPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	w.logFile = f

	// Load existing log entries
	if err := w.loadLog(); err != nil {
		w.logFile.Close()
		return nil, err
	}

	log.Info().
		Str("data_dir", dataDir).
		Uint64("current_term", w.currentTerm).
		Int("entries", len(w.entries)).
		Msg("WAL initialized")

	return w, nil
}

// --- raft.Storage interface implementation ---

func (w *WAL) GetCurrentTerm() (uint64, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.currentTerm, nil
}

func (w *WAL) SetCurrentTerm(term uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.currentTerm = term
	return w.saveMeta()
}

func (w *WAL) GetVotedFor() (string, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.votedFor, nil
}

func (w *WAL) SetVotedFor(nodeID string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.votedFor = nodeID
	return w.saveMeta()
}

func (w *WAL) AppendEntries(entries []raft.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	// Write entries to disk
	for _, entry := range entries {
		data, err := json.Marshal(entry)
		if err != nil {
			return err
		}

		if err := w.writeEntry(data); err != nil {
			return err
		}

		// Add to in-memory cache
		w.entries = append(w.entries, entry)
	}

	// Sync to disk
	if err := w.logFile.Sync(); err != nil {
		return err
	}

	return nil
}

func (w *WAL) GetEntry(index uint64) (*raft.LogEntry, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.getEntryLocked(index), nil
}

func (w *WAL) getEntryLocked(index uint64) *raft.LogEntry {
	if index < w.startIndex || index > w.lastIndexLocked() {
		return nil
	}

	arrIdx := int(index - w.startIndex)
	if arrIdx < 0 || arrIdx >= len(w.entries) {
		return nil
	}

	entry := w.entries[arrIdx]
	return &entry
}

func (w *WAL) GetEntriesFrom(startIndex uint64) ([]raft.LogEntry, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if startIndex > w.lastIndexLocked() {
		return nil, nil
	}

	if startIndex < w.startIndex {
		startIndex = w.startIndex
	}

	arrIdx := int(startIndex - w.startIndex)
	if arrIdx < 0 {
		arrIdx = 0
	}

	if arrIdx >= len(w.entries) {
		return nil, nil
	}

	// Return a copy to avoid race conditions
	result := make([]raft.LogEntry, len(w.entries)-arrIdx)
	copy(result, w.entries[arrIdx:])
	return result, nil
}

func (w *WAL) GetLastIndex() (uint64, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.lastIndexLocked(), nil
}

func (w *WAL) lastIndexLocked() uint64 {
	if len(w.entries) == 0 {
		return w.snapshotLastIndex
	}
	return w.entries[len(w.entries)-1].Index
}

func (w *WAL) GetLastTerm() (uint64, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if len(w.entries) == 0 {
		return w.snapshotLastTerm, nil
	}
	return w.entries[len(w.entries)-1].Term, nil
}

func (w *WAL) DeleteEntriesFrom(index uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if index < w.startIndex {
		return errors.New("cannot delete entries before snapshot")
	}

	arrIdx := int(index - w.startIndex)
	if arrIdx < 0 || arrIdx >= len(w.entries) {
		return nil
	}

	// Truncate in-memory entries
	w.entries = w.entries[:arrIdx]

	// Rewrite log file (simple approach - could optimize with truncation)
	return w.rewriteLog()
}

func (w *WAL) SaveSnapshot(snapshot raft.Snapshot) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Save snapshot data
	snapshotPath := filepath.Join(w.dataDir, snapshotFileName)
	data, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}

	if err := os.WriteFile(snapshotPath, data, 0644); err != nil {
		return err
	}

	// Update snapshot state
	w.snapshotLastIndex = snapshot.LastIncludedIndex
	w.snapshotLastTerm = snapshot.LastIncludedTerm

	// Remove entries covered by snapshot
	if snapshot.LastIncludedIndex >= w.startIndex {
		cutoff := int(snapshot.LastIncludedIndex - w.startIndex + 1)
		if cutoff >= len(w.entries) {
			w.entries = make([]raft.LogEntry, 0)
		} else {
			w.entries = w.entries[cutoff:]
		}
		w.startIndex = snapshot.LastIncludedIndex + 1
	}

	// Rewrite log file
	if err := w.rewriteLog(); err != nil {
		return err
	}

	// Save meta
	return w.saveMeta()
}

func (w *WAL) LoadSnapshot() (*raft.Snapshot, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	snapshotPath := filepath.Join(w.dataDir, snapshotFileName)
	data, err := os.ReadFile(snapshotPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var snapshot raft.Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return nil, err
	}

	return &snapshot, nil
}

func (w *WAL) GetSnapshotLastIndex() (uint64, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.snapshotLastIndex, nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.logFile != nil {
		return w.logFile.Close()
	}
	return nil
}

// --- Internal methods ---

func (w *WAL) loadMeta() error {
	metaPath := filepath.Join(w.dataDir, metaFileName)
	data, err := os.ReadFile(metaPath)
	if err != nil {
		return err
	}

	var meta persistentMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return err
	}

	w.currentTerm = meta.CurrentTerm
	w.votedFor = meta.VotedFor
	w.snapshotLastIndex = meta.SnapshotLastIndex
	w.snapshotLastTerm = meta.SnapshotLastTerm
	w.startIndex = meta.SnapshotLastIndex + 1

	return nil
}

func (w *WAL) saveMeta() error {
	meta := persistentMeta{
		CurrentTerm:       w.currentTerm,
		VotedFor:          w.votedFor,
		SnapshotLastIndex: w.snapshotLastIndex,
		SnapshotLastTerm:  w.snapshotLastTerm,
	}

	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}

	metaPath := filepath.Join(w.dataDir, metaFileName)
	return os.WriteFile(metaPath, data, 0644)
}

func (w *WAL) loadLog() error {
	// Seek to beginning
	if _, err := w.logFile.Seek(0, io.SeekStart); err != nil {
		return err
	}

	for {
		entry, err := w.readEntry()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Warn().Err(err).Msg("Error reading log entry, truncating")
			break
		}

		w.entries = append(w.entries, *entry)
	}

	return nil
}

func (w *WAL) writeEntry(data []byte) error {
	// Calculate CRC
	checksum := crc32.ChecksumIEEE(data)

	// Write header (length + CRC)
	header := make([]byte, entryHeaderSize)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(data)))
	binary.BigEndian.PutUint32(header[4:8], checksum)

	if _, err := w.logFile.Write(header); err != nil {
		return err
	}

	// Write data
	if _, err := w.logFile.Write(data); err != nil {
		return err
	}

	return nil
}

func (w *WAL) readEntry() (*raft.LogEntry, error) {
	// Read header
	header := make([]byte, entryHeaderSize)
	if _, err := io.ReadFull(w.logFile, header); err != nil {
		return nil, err
	}

	length := binary.BigEndian.Uint32(header[0:4])
	expectedCRC := binary.BigEndian.Uint32(header[4:8])

	// Read data
	data := make([]byte, length)
	if _, err := io.ReadFull(w.logFile, data); err != nil {
		return nil, err
	}

	// Verify CRC
	actualCRC := crc32.ChecksumIEEE(data)
	if actualCRC != expectedCRC {
		return nil, errors.New("CRC mismatch")
	}

	// Unmarshal entry
	var entry raft.LogEntry
	if err := json.Unmarshal(data, &entry); err != nil {
		return nil, err
	}

	return &entry, nil
}

func (w *WAL) rewriteLog() error {
	// Close current log file
	if err := w.logFile.Close(); err != nil {
		return err
	}

	// Create new log file
	logPath := filepath.Join(w.dataDir, logFileName)
	f, err := os.Create(logPath)
	if err != nil {
		return err
	}
	w.logFile = f

	// Write all entries
	for _, entry := range w.entries {
		data, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		if err := w.writeEntry(data); err != nil {
			return err
		}
	}

	// Sync
	return w.logFile.Sync()
}
