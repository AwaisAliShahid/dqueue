package queue

import (
	"encoding/json"
	"testing"
	"time"
)

func TestQueueEnqueueAndLease(t *testing.T) {
	q := NewQueue(30*time.Second, 3)

	// Create enqueue command
	cmd := NewEnqueueCommand("test-type", json.RawMessage(`{"key":"value"}`), 0, 3, "")
	cmdBytes, _ := json.Marshal(cmd)

	// Apply command
	err := q.ApplyCommand(cmdBytes)
	if err != nil {
		t.Fatalf("ApplyCommand failed: %v", err)
	}

	// Check stats
	stats := q.Stats()
	if stats.TotalEnqueued != 1 {
		t.Errorf("Expected 1 enqueued, got %d", stats.TotalEnqueued)
	}
	if stats.CurrentPending != 1 {
		t.Errorf("Expected 1 pending, got %d", stats.CurrentPending)
	}

	// Lease the task
	task, err := q.Lease("worker-1")
	if err != nil {
		t.Fatalf("Lease failed: %v", err)
	}

	if task.Type != "test-type" {
		t.Errorf("Expected type 'test-type', got '%s'", task.Type)
	}
	if task.WorkerID != "worker-1" {
		t.Errorf("Expected worker 'worker-1', got '%s'", task.WorkerID)
	}

	// Check stats after lease
	stats = q.Stats()
	if stats.CurrentPending != 0 {
		t.Errorf("Expected 0 pending after lease, got %d", stats.CurrentPending)
	}
	if stats.CurrentLeased != 1 {
		t.Errorf("Expected 1 leased, got %d", stats.CurrentLeased)
	}

	// No more tasks available
	_, err = q.Lease("worker-2")
	if err != ErrNoTasksAvailable {
		t.Errorf("Expected ErrNoTasksAvailable, got %v", err)
	}
}

func TestQueueAck(t *testing.T) {
	q := NewQueue(30*time.Second, 3)

	// Enqueue and lease
	cmd := NewEnqueueCommand("test", nil, 0, 3, "")
	cmdBytes, _ := json.Marshal(cmd)
	q.ApplyCommand(cmdBytes)

	task, _ := q.Lease("worker-1")

	// ACK the task
	ackCmd := NewAckCommand(task.ID, "worker-1")
	ackBytes, _ := json.Marshal(ackCmd)
	err := q.ApplyCommand(ackBytes)
	if err != nil {
		t.Fatalf("ACK command failed: %v", err)
	}

	// Check the task is completed
	completedTask, _ := q.GetTask(task.ID)
	if completedTask.State != TaskStateCompleted {
		t.Errorf("Expected state COMPLETED, got '%s'", completedTask.State)
	}

	// Check stats
	stats := q.Stats()
	if stats.TotalCompleted != 1 {
		t.Errorf("Expected 1 completed, got %d", stats.TotalCompleted)
	}
}

func TestQueueNackAndRetry(t *testing.T) {
	q := NewQueue(30*time.Second, 3)

	// Enqueue and lease
	cmd := NewEnqueueCommand("test", nil, 0, 3, "")
	cmdBytes, _ := json.Marshal(cmd)
	q.ApplyCommand(cmdBytes)

	task, _ := q.Lease("worker-1")

	// NACK the task
	nackCmd := NewNackCommand(task.ID, "worker-1", "test error")
	nackBytes, _ := json.Marshal(nackCmd)
	err := q.ApplyCommand(nackBytes)
	if err != nil {
		t.Fatalf("NACK command failed: %v", err)
	}

	// Task should be back to pending (ready for retry)
	stats := q.Stats()
	if stats.CurrentPending != 1 {
		t.Errorf("Expected 1 pending after NACK, got %d", stats.CurrentPending)
	}
	if stats.TotalFailed != 1 {
		t.Errorf("Expected 1 failed, got %d", stats.TotalFailed)
	}

	// Can lease again
	task2, err := q.Lease("worker-2")
	if err != nil {
		t.Fatalf("Re-lease failed: %v", err)
	}
	if task2.RetryCount != 1 {
		t.Errorf("Expected retry count 1, got %d", task2.RetryCount)
	}
}

func TestQueueIdempotencyKey(t *testing.T) {
	q := NewQueue(30*time.Second, 3)

	// Enqueue with idempotency key
	cmd1 := NewEnqueueCommand("test", nil, 0, 3, "unique-key-123")
	cmdBytes1, _ := json.Marshal(cmd1)
	q.ApplyCommand(cmdBytes1)

	// Enqueue again with same idempotency key
	cmd2 := NewEnqueueCommand("test", nil, 0, 3, "unique-key-123")
	cmdBytes2, _ := json.Marshal(cmd2)
	q.ApplyCommand(cmdBytes2)

	// Should only have one task
	stats := q.Stats()
	if stats.TotalEnqueued != 1 {
		t.Errorf("Expected 1 enqueued (idempotent), got %d", stats.TotalEnqueued)
	}

	// Can look up by idempotency key
	task, err := q.GetTaskByIdempotencyKey("unique-key-123")
	if err != nil {
		t.Fatalf("GetTaskByIdempotencyKey failed: %v", err)
	}
	if task.ID != cmd1.TaskID {
		t.Error("Should return the original task")
	}
}

func TestQueuePriority(t *testing.T) {
	q := NewQueue(30*time.Second, 3)

	// Enqueue tasks with different priorities
	lowPriority := NewEnqueueCommand("low", nil, 1, 3, "")
	midPriority := NewEnqueueCommand("mid", nil, 5, 3, "")
	highPriority := NewEnqueueCommand("high", nil, 10, 3, "")

	// Enqueue in order: low, high, mid
	q.ApplyCommand(mustMarshal(lowPriority))
	q.ApplyCommand(mustMarshal(highPriority))
	q.ApplyCommand(mustMarshal(midPriority))

	// Should lease in priority order: high, mid, low
	task1, _ := q.Lease("worker")
	if task1.Type != "high" {
		t.Errorf("Expected high priority first, got %s", task1.Type)
	}

	task2, _ := q.Lease("worker")
	if task2.Type != "mid" {
		t.Errorf("Expected mid priority second, got %s", task2.Type)
	}

	task3, _ := q.Lease("worker")
	if task3.Type != "low" {
		t.Errorf("Expected low priority third, got %s", task3.Type)
	}
}

func TestQueueLeaseExpiry(t *testing.T) {
	q := NewQueue(10*time.Millisecond, 3)

	// Enqueue and lease
	cmd := NewEnqueueCommand("test", nil, 0, 3, "")
	q.ApplyCommand(mustMarshal(cmd))

	task, _ := q.Lease("worker-1")

	// Wait for lease to expire
	time.Sleep(20 * time.Millisecond)

	// Expire leases
	expired := q.ExpireLeases()
	if len(expired) != 1 {
		t.Errorf("Expected 1 expired lease, got %d", len(expired))
	}
	if expired[0] != task.ID {
		t.Errorf("Wrong task expired")
	}

	// Task should be pending again
	stats := q.Stats()
	if stats.CurrentPending != 1 {
		t.Errorf("Expected 1 pending after expiry, got %d", stats.CurrentPending)
	}

	// Can lease again
	_, err := q.Lease("worker-2")
	if err != nil {
		t.Errorf("Should be able to re-lease expired task: %v", err)
	}
}

func TestQueueSnapshot(t *testing.T) {
	q := NewQueue(30*time.Second, 3)

	// Enqueue some tasks
	for i := 0; i < 5; i++ {
		cmd := NewEnqueueCommand("test", nil, i, 3, "")
		q.ApplyCommand(mustMarshal(cmd))
	}

	// Take snapshot
	snapshot, err := q.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}

	// Create new queue and restore
	q2 := NewQueue(30*time.Second, 3)
	err = q2.RestoreSnapshot(snapshot)
	if err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}

	// Check state matches
	stats1 := q.Stats()
	stats2 := q2.Stats()

	if stats1.TotalEnqueued != stats2.TotalEnqueued {
		t.Errorf("Enqueued mismatch: %d vs %d", stats1.TotalEnqueued, stats2.TotalEnqueued)
	}
	if stats1.CurrentPending != stats2.CurrentPending {
		t.Errorf("Pending mismatch: %d vs %d", stats1.CurrentPending, stats2.CurrentPending)
	}
}

func mustMarshal(v interface{}) []byte {
	b, _ := json.Marshal(v)
	return b
}
