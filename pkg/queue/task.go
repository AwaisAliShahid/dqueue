package queue

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// TaskState represents the current state of a task in its lifecycle
type TaskState string

const (
	// TaskStatePending means the task is ready to be leased by a worker
	TaskStatePending TaskState = "PENDING"

	// TaskStateLeased means the task is currently being processed by a worker
	TaskStateLeased TaskState = "LEASED"

	// TaskStateCompleted means the task was successfully processed
	TaskStateCompleted TaskState = "COMPLETED"

	// TaskStateFailed means the task failed but may be retried
	TaskStateFailed TaskState = "FAILED"

	// TaskStateDeadLetter means the task has exhausted all retries
	TaskStateDeadLetter TaskState = "DEAD_LETTER"
)

// Task represents a unit of work in the queue
type Task struct {
	// ID is the unique identifier for the task
	ID string `json:"id"`

	// Type is an application-defined task type (e.g., "send-email", "process-image")
	Type string `json:"type"`

	// Payload is the task data (JSON-encoded)
	Payload json.RawMessage `json:"payload"`

	// State is the current state of the task
	State TaskState `json:"state"`

	// Priority is the task priority (higher = more urgent)
	Priority int `json:"priority"`

	// RetryCount is the number of times this task has been retried
	RetryCount int `json:"retry_count"`

	// MaxRetries is the maximum number of retries allowed
	MaxRetries int `json:"max_retries"`

	// CreatedAt is when the task was enqueued
	CreatedAt time.Time `json:"created_at"`

	// UpdatedAt is when the task was last modified
	UpdatedAt time.Time `json:"updated_at"`

	// LeasedAt is when the task was leased (nil if not leased)
	LeasedAt *time.Time `json:"leased_at,omitempty"`

	// LeaseExpiresAt is when the current lease expires
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`

	// WorkerID is the ID of the worker that has leased this task
	WorkerID string `json:"worker_id,omitempty"`

	// CompletedAt is when the task was completed (nil if not completed)
	CompletedAt *time.Time `json:"completed_at,omitempty"`

	// FailedAt is when the task last failed
	FailedAt *time.Time `json:"failed_at,omitempty"`

	// FailureReason stores the last failure reason
	FailureReason string `json:"failure_reason,omitempty"`

	// NextRetryAt is when the task should be retried (for failed tasks)
	NextRetryAt *time.Time `json:"next_retry_at,omitempty"`

	// IdempotencyKey is an optional client-provided key for deduplication
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

// NewTask creates a new task with the given type and payload
func NewTask(taskType string, payload json.RawMessage, opts ...TaskOption) *Task {
	now := time.Now()
	t := &Task{
		ID:         uuid.New().String(),
		Type:       taskType,
		Payload:    payload,
		State:      TaskStatePending,
		Priority:   0,
		RetryCount: 0,
		MaxRetries: 3, // default
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	for _, opt := range opts {
		opt(t)
	}

	return t
}

// TaskOption is a function that modifies a task during creation
type TaskOption func(*Task)

// WithPriority sets the task priority
func WithPriority(priority int) TaskOption {
	return func(t *Task) {
		t.Priority = priority
	}
}

// WithMaxRetries sets the maximum number of retries
func WithMaxRetries(maxRetries int) TaskOption {
	return func(t *Task) {
		t.MaxRetries = maxRetries
	}
}

// WithIdempotencyKey sets the idempotency key for deduplication
func WithIdempotencyKey(key string) TaskOption {
	return func(t *Task) {
		t.IdempotencyKey = key
	}
}

// Errors for state transitions
var (
	ErrInvalidTransition = errors.New("invalid state transition")
	ErrTaskNotLeased     = errors.New("task is not currently leased")
	ErrTaskNotPending    = errors.New("task is not pending")
	ErrTaskCompleted     = errors.New("task is already completed")
	ErrMaxRetriesReached = errors.New("maximum retries reached")
)

// CanLease returns true if the task can be leased
func (t *Task) CanLease() bool {
	return t.State == TaskStatePending
}

// Lease transitions the task from PENDING to LEASED
func (t *Task) Lease(workerID string, leaseDuration time.Duration) error {
	if t.State != TaskStatePending {
		return ErrTaskNotPending
	}

	now := time.Now()
	expiresAt := now.Add(leaseDuration)

	t.State = TaskStateLeased
	t.WorkerID = workerID
	t.LeasedAt = &now
	t.LeaseExpiresAt = &expiresAt
	t.UpdatedAt = now

	return nil
}

// CanAck returns true if the task can be acknowledged
func (t *Task) CanAck() bool {
	return t.State == TaskStateLeased
}

// Ack transitions the task from LEASED to COMPLETED
func (t *Task) Ack() error {
	if t.State != TaskStateLeased {
		return ErrTaskNotLeased
	}

	now := time.Now()
	t.State = TaskStateCompleted
	t.CompletedAt = &now
	t.UpdatedAt = now
	t.WorkerID = ""
	t.LeasedAt = nil
	t.LeaseExpiresAt = nil

	return nil
}

// CanNack returns true if the task can be nacked
func (t *Task) CanNack() bool {
	return t.State == TaskStateLeased
}

// Nack transitions the task from LEASED to FAILED (and schedules retry if possible)
func (t *Task) Nack(reason string) error {
	if t.State != TaskStateLeased {
		return ErrTaskNotLeased
	}

	now := time.Now()
	t.State = TaskStateFailed
	t.FailedAt = &now
	t.FailureReason = reason
	t.RetryCount++
	t.UpdatedAt = now
	t.WorkerID = ""
	t.LeasedAt = nil
	t.LeaseExpiresAt = nil

	// Check if we should dead-letter
	if t.RetryCount >= t.MaxRetries {
		t.State = TaskStateDeadLetter
		return nil
	}

	// Schedule retry with exponential backoff
	backoff := calculateBackoff(t.RetryCount)
	retryAt := now.Add(backoff)
	t.NextRetryAt = &retryAt

	return nil
}

// ScheduleRetry moves the task back to PENDING after backoff
func (t *Task) ScheduleRetry() error {
	if t.State != TaskStateFailed {
		return ErrInvalidTransition
	}

	now := time.Now()
	t.State = TaskStatePending
	t.UpdatedAt = now
	t.NextRetryAt = nil
	t.FailedAt = nil

	return nil
}

// IsLeaseExpired returns true if the task's lease has expired
func (t *Task) IsLeaseExpired() bool {
	if t.State != TaskStateLeased || t.LeaseExpiresAt == nil {
		return false
	}
	return time.Now().After(*t.LeaseExpiresAt)
}

// ExpireLease moves the task back to PENDING when lease expires
func (t *Task) ExpireLease() error {
	if t.State != TaskStateLeased {
		return ErrTaskNotLeased
	}

	now := time.Now()
	t.State = TaskStatePending
	t.UpdatedAt = now
	t.WorkerID = ""
	t.LeasedAt = nil
	t.LeaseExpiresAt = nil

	return nil
}

// IsTerminal returns true if the task is in a terminal state
func (t *Task) IsTerminal() bool {
	return t.State == TaskStateCompleted || t.State == TaskStateDeadLetter
}

// ShouldRetryNow returns true if the task is ready for retry
func (t *Task) ShouldRetryNow() bool {
	if t.State != TaskStateFailed || t.NextRetryAt == nil {
		return false
	}
	return time.Now().After(*t.NextRetryAt)
}

// calculateBackoff returns the backoff duration for the given retry count
// Uses exponential backoff: 1s, 2s, 4s, 8s, 16s, ... capped at 5 minutes
func calculateBackoff(retryCount int) time.Duration {
	base := time.Second
	backoff := base * time.Duration(1<<uint(retryCount-1))

	maxBackoff := 5 * time.Minute
	if backoff > maxBackoff {
		backoff = maxBackoff
	}

	return backoff
}

// TaskSummary is a lightweight representation of a task for API responses
type TaskSummary struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	State     TaskState `json:"state"`
	Priority  int       `json:"priority"`
	CreatedAt time.Time `json:"created_at"`
}

// Summary returns a lightweight summary of the task
func (t *Task) Summary() TaskSummary {
	return TaskSummary{
		ID:        t.ID,
		Type:      t.Type,
		State:     t.State,
		Priority:  t.Priority,
		CreatedAt: t.CreatedAt,
	}
}
