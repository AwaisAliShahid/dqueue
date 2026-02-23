package queue

import (
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
)

// CommandType represents the type of command in the Raft log
type CommandType string

const (
	CommandEnqueue    CommandType = "ENQUEUE"
	CommandAck        CommandType = "ACK"
	CommandNack       CommandType = "NACK"
	CommandDeadLetter CommandType = "DEAD_LETTER"
)

// Command represents a single command that gets replicated via Raft
// This is what gets written to the Raft log (not a separate WAL)
type Command struct {
	Type      CommandType     `json:"type"`
	TaskID    string          `json:"task_id"`
	TaskType  string          `json:"task_type,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Priority  int             `json:"priority,omitempty"`
	MaxRetries int            `json:"max_retries,omitempty"`
	WorkerID  string          `json:"worker_id,omitempty"`
	Reason    string          `json:"reason,omitempty"`
	Timestamp time.Time       `json:"timestamp"`

	// IdempotencyKey for deduplication (production-grade feature)
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

// Errors
var (
	ErrTaskNotFound       = errors.New("task not found")
	ErrDuplicateTask      = errors.New("duplicate task (idempotency key exists)")
	ErrNotLeader          = errors.New("not the leader")
	ErrNoTasksAvailable   = errors.New("no tasks available")
	ErrLeaseNotHeld       = errors.New("lease not held by this worker")
)

// Lease represents a leader-local lease (not replicated via Raft)
// This is a conscious design choice for throughput - see docs/raft.md
type Lease struct {
	TaskID    string
	WorkerID  string
	ExpiresAt time.Time
}

// Queue manages the task queue state
// State is derived by applying committed Raft log entries (event sourcing)
// Leases are leader-local for performance (Option A from design)
type Queue struct {
	mu sync.RWMutex

	// Tasks indexed by ID - derived from committed Raft entries
	tasks map[string]*Task

	// Pending tasks ordered by priority (higher first) then creation time
	// This is rebuilt from tasks map
	pendingIndex []*Task

	// Idempotency keys for deduplication
	idempotencyKeys map[string]string // key -> taskID

	// Leader-local leases (NOT replicated - see docs for rationale)
	// If leader dies, leases expire and tasks become available again
	leases map[string]*Lease // taskID -> Lease

	// Configuration
	visibilityTimeout time.Duration // SQS terminology for lease duration
	defaultMaxRetries int

	// Metrics (for observability)
	stats QueueStats
}

// QueueStats holds queue metrics
type QueueStats struct {
	TotalEnqueued   int64
	TotalCompleted  int64
	TotalFailed     int64
	TotalDeadLetter int64
	CurrentPending  int64
	CurrentLeased   int64
}

// NewQueue creates a new task queue
func NewQueue(visibilityTimeout time.Duration, maxRetries int) *Queue {
	return &Queue{
		tasks:             make(map[string]*Task),
		pendingIndex:      make([]*Task, 0),
		idempotencyKeys:   make(map[string]string),
		leases:            make(map[string]*Lease),
		visibilityTimeout: visibilityTimeout,
		defaultMaxRetries: maxRetries,
	}
}

// --- Command Creation (these create commands to be submitted to Raft) ---

// NewEnqueueCommand creates an ENQUEUE command
func NewEnqueueCommand(taskType string, payload json.RawMessage, priority int, maxRetries int, idempotencyKey string) Command {
	return Command{
		Type:           CommandEnqueue,
		TaskID:         uuid.New().String(),
		TaskType:       taskType,
		Payload:        payload,
		Priority:       priority,
		MaxRetries:     maxRetries,
		IdempotencyKey: idempotencyKey,
		Timestamp:      time.Now(),
	}
}

// NewAckCommand creates an ACK command
func NewAckCommand(taskID string, workerID string) Command {
	return Command{
		Type:      CommandAck,
		TaskID:    taskID,
		WorkerID:  workerID,
		Timestamp: time.Now(),
	}
}

// NewNackCommand creates a NACK command
func NewNackCommand(taskID string, workerID string, reason string) Command {
	return Command{
		Type:      CommandNack,
		TaskID:    taskID,
		WorkerID:  workerID,
		Reason:    reason,
		Timestamp: time.Now(),
	}
}

// NewDeadLetterCommand creates a DEAD_LETTER command
func NewDeadLetterCommand(taskID string, reason string) Command {
	return Command{
		Type:      CommandDeadLetter,
		TaskID:    taskID,
		Reason:    reason,
		Timestamp: time.Now(),
	}
}

// --- Command Application (called when Raft commits an entry) ---

// ApplyCommand applies a committed command to the queue state
// This is called by the Raft state machine after consensus
func (q *Queue) ApplyCommand(cmdBytes []byte) error {
	var cmd Command
	if err := json.Unmarshal(cmdBytes, &cmd); err != nil {
		return err
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	switch cmd.Type {
	case CommandEnqueue:
		return q.applyEnqueue(cmd)
	case CommandAck:
		return q.applyAck(cmd)
	case CommandNack:
		return q.applyNack(cmd)
	case CommandDeadLetter:
		return q.applyDeadLetter(cmd)
	default:
		return errors.New("unknown command type")
	}
}

func (q *Queue) applyEnqueue(cmd Command) error {
	// Check idempotency key
	if cmd.IdempotencyKey != "" {
		if existingID, exists := q.idempotencyKeys[cmd.IdempotencyKey]; exists {
			// Return existing task ID (idempotent behavior)
			_ = existingID // Already exists, no-op
			return nil
		}
		q.idempotencyKeys[cmd.IdempotencyKey] = cmd.TaskID
	}

	maxRetries := cmd.MaxRetries
	if maxRetries == 0 {
		maxRetries = q.defaultMaxRetries
	}

	task := &Task{
		ID:         cmd.TaskID,
		Type:       cmd.TaskType,
		Payload:    cmd.Payload,
		State:      TaskStatePending,
		Priority:   cmd.Priority,
		MaxRetries: maxRetries,
		CreatedAt:  cmd.Timestamp,
		UpdatedAt:  cmd.Timestamp,
		IdempotencyKey: cmd.IdempotencyKey,
	}

	q.tasks[task.ID] = task
	q.addToPendingIndex(task)
	q.stats.TotalEnqueued++
	q.stats.CurrentPending++

	return nil
}

func (q *Queue) applyAck(cmd Command) error {
	task, exists := q.tasks[cmd.TaskID]
	if !exists {
		return ErrTaskNotFound
	}

	// Task might have been leased (leader-local) or might be re-applying after recovery
	task.State = TaskStateCompleted
	task.CompletedAt = &cmd.Timestamp
	task.UpdatedAt = cmd.Timestamp
	task.WorkerID = ""
	task.LeasedAt = nil
	task.LeaseExpiresAt = nil

	// Remove from pending index if present
	q.removeFromPendingIndex(task.ID)

	// Clean up lease
	delete(q.leases, task.ID)

	q.stats.TotalCompleted++
	if q.stats.CurrentLeased > 0 {
		q.stats.CurrentLeased--
	}

	return nil
}

func (q *Queue) applyNack(cmd Command) error {
	task, exists := q.tasks[cmd.TaskID]
	if !exists {
		return ErrTaskNotFound
	}

	task.RetryCount++
	task.FailedAt = &cmd.Timestamp
	task.FailureReason = cmd.Reason
	task.UpdatedAt = cmd.Timestamp
	task.WorkerID = ""
	task.LeasedAt = nil
	task.LeaseExpiresAt = nil

	// Clean up lease
	delete(q.leases, task.ID)

	// Check if we should dead-letter
	if task.RetryCount >= task.MaxRetries {
		task.State = TaskStateDeadLetter
		q.stats.TotalDeadLetter++
	} else {
		// Schedule retry with backoff
		task.State = TaskStatePending
		q.addToPendingIndex(task)
		q.stats.CurrentPending++
	}

	q.stats.TotalFailed++
	if q.stats.CurrentLeased > 0 {
		q.stats.CurrentLeased--
	}

	return nil
}

func (q *Queue) applyDeadLetter(cmd Command) error {
	task, exists := q.tasks[cmd.TaskID]
	if !exists {
		return ErrTaskNotFound
	}

	task.State = TaskStateDeadLetter
	task.FailureReason = cmd.Reason
	task.UpdatedAt = cmd.Timestamp

	q.removeFromPendingIndex(task.ID)
	delete(q.leases, task.ID)

	q.stats.TotalDeadLetter++

	return nil
}

// --- Lease Operations (leader-local, not replicated) ---

// Lease acquires a task for processing (leader-local operation)
// This does NOT go through Raft for performance reasons
// If leader dies, leases are lost and tasks become available
func (q *Queue) Lease(workerID string) (*Task, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	// Find next available pending task (not already leased)
	for _, task := range q.pendingIndex {
		if _, leased := q.leases[task.ID]; !leased {
			// Acquire lease
			now := time.Now()
			expiresAt := now.Add(q.visibilityTimeout)

			q.leases[task.ID] = &Lease{
				TaskID:    task.ID,
				WorkerID:  workerID,
				ExpiresAt: expiresAt,
			}

			// Update task (leader-local state)
			task.State = TaskStateLeased
			task.WorkerID = workerID
			task.LeasedAt = &now
			task.LeaseExpiresAt = &expiresAt
			task.UpdatedAt = now

			q.removeFromPendingIndex(task.ID)
			q.stats.CurrentPending--
			q.stats.CurrentLeased++

			// Return a copy to avoid race conditions
			taskCopy := *task
			return &taskCopy, nil
		}
	}

	return nil, ErrNoTasksAvailable
}

// ValidateLease checks if a worker holds the lease for a task
func (q *Queue) ValidateLease(taskID, workerID string) bool {
	q.mu.RLock()
	defer q.mu.RUnlock()

	lease, exists := q.leases[taskID]
	if !exists {
		return false
	}

	return lease.WorkerID == workerID && time.Now().Before(lease.ExpiresAt)
}

// ExpireLeases checks for expired leases and returns tasks to pending
// This should be called periodically by the scheduler
func (q *Queue) ExpireLeases() []string {
	q.mu.Lock()
	defer q.mu.Unlock()

	var expired []string
	now := time.Now()

	for taskID, lease := range q.leases {
		if now.After(lease.ExpiresAt) {
			task, exists := q.tasks[taskID]
			if exists && task.State == TaskStateLeased {
				task.State = TaskStatePending
				task.WorkerID = ""
				task.LeasedAt = nil
				task.LeaseExpiresAt = nil
				task.UpdatedAt = now

				q.addToPendingIndex(task)
				q.stats.CurrentPending++
				q.stats.CurrentLeased--
			}

			delete(q.leases, taskID)
			expired = append(expired, taskID)
		}
	}

	return expired
}

// --- Query Operations ---

// GetTask returns a task by ID
func (q *Queue) GetTask(taskID string) (*Task, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	task, exists := q.tasks[taskID]
	if !exists {
		return nil, ErrTaskNotFound
	}

	// Return a copy
	taskCopy := *task
	return &taskCopy, nil
}

// GetTaskByIdempotencyKey returns a task by its idempotency key
func (q *Queue) GetTaskByIdempotencyKey(key string) (*Task, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	taskID, exists := q.idempotencyKeys[key]
	if !exists {
		return nil, ErrTaskNotFound
	}

	task, exists := q.tasks[taskID]
	if !exists {
		return nil, ErrTaskNotFound
	}

	taskCopy := *task
	return &taskCopy, nil
}

// Stats returns current queue statistics
func (q *Queue) Stats() QueueStats {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.stats
}

// ListTasks returns tasks filtered by state (for admin/debugging)
func (q *Queue) ListTasks(state TaskState, limit int) []*Task {
	q.mu.RLock()
	defer q.mu.RUnlock()

	var result []*Task
	for _, task := range q.tasks {
		if task.State == state {
			taskCopy := *task
			result = append(result, &taskCopy)
			if limit > 0 && len(result) >= limit {
				break
			}
		}
	}
	return result
}

// --- Snapshot and Recovery (for Raft snapshots) ---

// Snapshot returns a serialized snapshot of the queue state
func (q *Queue) Snapshot() ([]byte, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	snapshot := struct {
		Tasks           map[string]*Task  `json:"tasks"`
		IdempotencyKeys map[string]string `json:"idempotency_keys"`
		Stats           QueueStats        `json:"stats"`
	}{
		Tasks:           q.tasks,
		IdempotencyKeys: q.idempotencyKeys,
		Stats:           q.stats,
	}

	return json.Marshal(snapshot)
}

// RestoreSnapshot restores queue state from a snapshot
func (q *Queue) RestoreSnapshot(data []byte) error {
	var snapshot struct {
		Tasks           map[string]*Task  `json:"tasks"`
		IdempotencyKeys map[string]string `json:"idempotency_keys"`
		Stats           QueueStats        `json:"stats"`
	}

	if err := json.Unmarshal(data, &snapshot); err != nil {
		return err
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.tasks = snapshot.Tasks
	q.idempotencyKeys = snapshot.IdempotencyKeys
	q.stats = snapshot.Stats
	q.leases = make(map[string]*Lease) // Leases are not persisted

	// Rebuild pending index
	q.pendingIndex = make([]*Task, 0)
	for _, task := range q.tasks {
		if task.State == TaskStatePending {
			q.addToPendingIndex(task)
		}
	}

	return nil
}

// ClearLeases removes all leases (called on leader step-down)
func (q *Queue) ClearLeases() {
	q.mu.Lock()
	defer q.mu.Unlock()

	for taskID := range q.leases {
		if task, exists := q.tasks[taskID]; exists && task.State == TaskStateLeased {
			task.State = TaskStatePending
			task.WorkerID = ""
			task.LeasedAt = nil
			task.LeaseExpiresAt = nil
			q.addToPendingIndex(task)
		}
	}

	q.leases = make(map[string]*Lease)
}

// --- Internal helpers ---

func (q *Queue) addToPendingIndex(task *Task) {
	// Insert in priority order (higher priority first, then older first)
	idx := 0
	for i, t := range q.pendingIndex {
		if task.Priority > t.Priority || (task.Priority == t.Priority && task.CreatedAt.Before(t.CreatedAt)) {
			idx = i
			break
		}
		idx = i + 1
	}

	// Insert at idx
	q.pendingIndex = append(q.pendingIndex, nil)
	copy(q.pendingIndex[idx+1:], q.pendingIndex[idx:])
	q.pendingIndex[idx] = task
}

func (q *Queue) removeFromPendingIndex(taskID string) {
	for i, t := range q.pendingIndex {
		if t.ID == taskID {
			q.pendingIndex = append(q.pendingIndex[:i], q.pendingIndex[i+1:]...)
			return
		}
	}
}
