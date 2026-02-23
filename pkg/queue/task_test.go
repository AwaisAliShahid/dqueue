package queue

import (
	"encoding/json"
	"testing"
	"time"
)

func TestNewTask(t *testing.T) {
	payload := json.RawMessage(`{"key": "value"}`)
	task := NewTask("test-type", payload, WithPriority(10), WithMaxRetries(5))

	if task.ID == "" {
		t.Error("Task ID should not be empty")
	}
	if task.Type != "test-type" {
		t.Errorf("Expected type 'test-type', got '%s'", task.Type)
	}
	if task.State != TaskStatePending {
		t.Errorf("Expected state PENDING, got '%s'", task.State)
	}
	if task.Priority != 10 {
		t.Errorf("Expected priority 10, got %d", task.Priority)
	}
	if task.MaxRetries != 5 {
		t.Errorf("Expected max retries 5, got %d", task.MaxRetries)
	}
}

func TestTaskLease(t *testing.T) {
	task := NewTask("test", nil)

	// Should be able to lease
	if !task.CanLease() {
		t.Error("New task should be leasable")
	}

	// Lease the task
	err := task.Lease("worker-1", 30*time.Second)
	if err != nil {
		t.Errorf("Lease failed: %v", err)
	}

	if task.State != TaskStateLeased {
		t.Errorf("Expected state LEASED, got '%s'", task.State)
	}
	if task.WorkerID != "worker-1" {
		t.Errorf("Expected worker 'worker-1', got '%s'", task.WorkerID)
	}
	if task.LeasedAt == nil {
		t.Error("LeasedAt should be set")
	}
	if task.LeaseExpiresAt == nil {
		t.Error("LeaseExpiresAt should be set")
	}

	// Should not be able to lease again
	if task.CanLease() {
		t.Error("Leased task should not be leasable")
	}

	err = task.Lease("worker-2", 30*time.Second)
	if err != ErrTaskNotPending {
		t.Errorf("Expected ErrTaskNotPending, got %v", err)
	}
}

func TestTaskAck(t *testing.T) {
	task := NewTask("test", nil)
	task.Lease("worker-1", 30*time.Second)

	// Ack the task
	err := task.Ack()
	if err != nil {
		t.Errorf("Ack failed: %v", err)
	}

	if task.State != TaskStateCompleted {
		t.Errorf("Expected state COMPLETED, got '%s'", task.State)
	}
	if task.CompletedAt == nil {
		t.Error("CompletedAt should be set")
	}
	if task.WorkerID != "" {
		t.Error("WorkerID should be cleared")
	}

	// Should not be able to ack again
	err = task.Ack()
	if err != ErrTaskNotLeased {
		t.Errorf("Expected ErrTaskNotLeased, got %v", err)
	}
}

func TestTaskNack(t *testing.T) {
	task := NewTask("test", nil, WithMaxRetries(3))
	task.Lease("worker-1", 30*time.Second)

	// First nack - should go to failed and schedule retry
	err := task.Nack("error 1")
	if err != nil {
		t.Errorf("Nack failed: %v", err)
	}

	if task.State != TaskStateFailed {
		t.Errorf("Expected state FAILED, got '%s'", task.State)
	}
	if task.RetryCount != 1 {
		t.Errorf("Expected retry count 1, got %d", task.RetryCount)
	}
	if task.NextRetryAt == nil {
		t.Error("NextRetryAt should be set for retry")
	}

	// Retry and nack again
	task.ScheduleRetry()
	task.Lease("worker-1", 30*time.Second)
	task.Nack("error 2")

	task.ScheduleRetry()
	task.Lease("worker-1", 30*time.Second)
	task.Nack("error 3")

	// After max retries, should be dead-lettered
	if task.State != TaskStateDeadLetter {
		t.Errorf("Expected state DEAD_LETTER after max retries, got '%s'", task.State)
	}
}

func TestTaskLeaseExpiry(t *testing.T) {
	task := NewTask("test", nil)
	task.Lease("worker-1", 1*time.Millisecond)

	// Wait for expiry
	time.Sleep(5 * time.Millisecond)

	if !task.IsLeaseExpired() {
		t.Error("Lease should be expired")
	}

	// Expire the lease
	err := task.ExpireLease()
	if err != nil {
		t.Errorf("ExpireLease failed: %v", err)
	}

	if task.State != TaskStatePending {
		t.Errorf("Expected state PENDING after lease expiry, got '%s'", task.State)
	}
	if task.WorkerID != "" {
		t.Error("WorkerID should be cleared")
	}
}

func TestCalculateBackoff(t *testing.T) {
	tests := []struct {
		retryCount int
		minExpected time.Duration
		maxExpected time.Duration
	}{
		{1, 1 * time.Second, 1 * time.Second},
		{2, 2 * time.Second, 2 * time.Second},
		{3, 4 * time.Second, 4 * time.Second},
		{4, 8 * time.Second, 8 * time.Second},
		{10, 5 * time.Minute, 5 * time.Minute}, // Should be capped
	}

	for _, tt := range tests {
		backoff := calculateBackoff(tt.retryCount)
		if backoff < tt.minExpected || backoff > tt.maxExpected {
			t.Errorf("Backoff for retry %d: expected between %v and %v, got %v",
				tt.retryCount, tt.minExpected, tt.maxExpected, backoff)
		}
	}
}
