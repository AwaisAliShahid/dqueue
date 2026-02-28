package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/AwaisAliShahid/dqueue/pkg/queue"
	"github.com/AwaisAliShahid/dqueue/pkg/raft"
	"github.com/rs/zerolog/log"
)

// HTTPAPI provides the HTTP API for task operations
type HTTPAPI struct {
	queue    *queue.Queue
	raftNode *raft.Node
}

// NewHTTPAPI creates a new HTTP API handler
func NewHTTPAPI(q *queue.Queue, node *raft.Node) *HTTPAPI {
	return &HTTPAPI{
		queue:    q,
		raftNode: node,
	}
}

// Handler returns the HTTP handler for the API
func (api *HTTPAPI) Handler() http.Handler {
	mux := http.NewServeMux()

	// Task operations
	mux.HandleFunc("/tasks", api.handleTasks)
	mux.HandleFunc("/tasks/lease", api.handleLease)
	mux.HandleFunc("/tasks/", api.handleTaskByID) // Handles /tasks/{id}, /tasks/{id}/ack, /tasks/{id}/nack

	// Admin/monitoring
	mux.HandleFunc("/health", api.handleHealth)
	mux.HandleFunc("/stats", api.handleStats)
	mux.HandleFunc("/raft/stats", api.handleRaftStats)

	// Wrap with logging middleware
	return loggingMiddleware(mux)
}

// --- Request/Response types ---

type EnqueueRequest struct {
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority,omitempty"`
	MaxRetries     int             `json:"max_retries,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
}

type EnqueueResponse struct {
	TaskID string `json:"task_id"`
}

type LeaseRequest struct {
	WorkerID string `json:"worker_id"`
}

type AckRequest struct {
	WorkerID string `json:"worker_id"`
}

type NackRequest struct {
	WorkerID string `json:"worker_id"`
	Reason   string `json:"reason,omitempty"`
}

type ErrorResponse struct {
	Error   string `json:"error"`
	Code    string `json:"code,omitempty"`
	Leader  string `json:"leader,omitempty"` // For redirecting to leader
}

type HealthResponse struct {
	Status    string `json:"status"`
	NodeID    string `json:"node_id"`
	IsLeader  bool   `json:"is_leader"`
	RaftState string `json:"raft_state"`
}

type StatsResponse struct {
	Queue queue.QueueStats `json:"queue"`
	Raft  raft.NodeStats   `json:"raft"`
}

// --- Handlers ---

func (api *HTTPAPI) handleTasks(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		api.enqueueTask(w, r)
	case http.MethodGet:
		api.listTasks(w, r)
	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

func (api *HTTPAPI) enqueueTask(w http.ResponseWriter, r *http.Request) {
	// Check if we're the leader
	if !api.raftNode.IsLeader() {
		api.respondNotLeader(w)
		return
	}

	var req EnqueueRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.respondError(w, http.StatusBadRequest, "Invalid request body", "INVALID_REQUEST")
		return
	}

	if req.Type == "" {
		api.respondError(w, http.StatusBadRequest, "Task type is required", "MISSING_TYPE")
		return
	}

	// Check idempotency key first
	if req.IdempotencyKey != "" {
		if existing, err := api.queue.GetTaskByIdempotencyKey(req.IdempotencyKey); err == nil {
			// Task already exists - return existing ID (idempotent behavior)
			api.respondJSON(w, http.StatusOK, EnqueueResponse{TaskID: existing.ID})
			return
		}
	}

	// Create command
	cmd := queue.NewEnqueueCommand(req.Type, req.Payload, req.Priority, req.MaxRetries, req.IdempotencyKey)
	cmdBytes, err := json.Marshal(cmd)
	if err != nil {
		api.respondError(w, http.StatusInternalServerError, "Failed to create command", "INTERNAL_ERROR")
		return
	}

	// Submit to Raft
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	if err := api.raftNode.Propose(ctx, cmdBytes); err != nil {
		if err == raft.ErrNotLeader {
			api.respondNotLeader(w)
			return
		}
		log.Error().Err(err).Msg("Failed to propose enqueue command")
		api.respondError(w, http.StatusInternalServerError, "Failed to enqueue task", "RAFT_ERROR")
		return
	}

	api.respondJSON(w, http.StatusCreated, EnqueueResponse{TaskID: cmd.TaskID})
}

func (api *HTTPAPI) listTasks(w http.ResponseWriter, r *http.Request) {
	state := queue.TaskState(r.URL.Query().Get("state"))
	if state == "" {
		state = queue.TaskStatePending
	}

	tasks := api.queue.ListTasks(state, 100)
	api.respondJSON(w, http.StatusOK, tasks)
}

func (api *HTTPAPI) handleLease(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Leases are leader-local (not replicated via Raft)
	if !api.raftNode.IsLeader() {
		api.respondNotLeader(w)
		return
	}

	var req LeaseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.respondError(w, http.StatusBadRequest, "Invalid request body", "INVALID_REQUEST")
		return
	}

	if req.WorkerID == "" {
		api.respondError(w, http.StatusBadRequest, "Worker ID is required", "MISSING_WORKER_ID")
		return
	}

	task, err := api.queue.Lease(req.WorkerID)
	if err != nil {
		if err == queue.ErrNoTasksAvailable {
			api.respondError(w, http.StatusNotFound, "No tasks available", "NO_TASKS")
			return
		}
		api.respondError(w, http.StatusInternalServerError, err.Error(), "LEASE_ERROR")
		return
	}

	api.respondJSON(w, http.StatusOK, task)
}

func (api *HTTPAPI) handleTaskByID(w http.ResponseWriter, r *http.Request) {
	// Parse path: /tasks/{id} or /tasks/{id}/ack or /tasks/{id}/nack
	path := r.URL.Path[len("/tasks/"):]

	var taskID, action string
	if idx := findChar(path, '/'); idx != -1 {
		taskID = path[:idx]
		action = path[idx+1:]
	} else {
		taskID = path
		action = ""
	}

	switch action {
	case "":
		if r.Method == http.MethodGet {
			api.getTask(w, r, taskID)
		} else {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	case "ack":
		if r.Method == http.MethodPost {
			api.ackTask(w, r, taskID)
		} else {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	case "nack":
		if r.Method == http.MethodPost {
			api.nackTask(w, r, taskID)
		} else {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	default:
		http.NotFound(w, r)
	}
}

func (api *HTTPAPI) getTask(w http.ResponseWriter, r *http.Request, taskID string) {
	task, err := api.queue.GetTask(taskID)
	if err != nil {
		if err == queue.ErrTaskNotFound {
			api.respondError(w, http.StatusNotFound, "Task not found", "NOT_FOUND")
			return
		}
		api.respondError(w, http.StatusInternalServerError, err.Error(), "INTERNAL_ERROR")
		return
	}

	api.respondJSON(w, http.StatusOK, task)
}

func (api *HTTPAPI) ackTask(w http.ResponseWriter, r *http.Request, taskID string) {
	if !api.raftNode.IsLeader() {
		api.respondNotLeader(w)
		return
	}

	var req AckRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.respondError(w, http.StatusBadRequest, "Invalid request body", "INVALID_REQUEST")
		return
	}

	// Validate lease
	if !api.queue.ValidateLease(taskID, req.WorkerID) {
		api.respondError(w, http.StatusConflict, "Lease not held or expired", "LEASE_INVALID")
		return
	}

	// Create and submit ACK command
	cmd := queue.NewAckCommand(taskID, req.WorkerID)
	cmdBytes, _ := json.Marshal(cmd)

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	if err := api.raftNode.Propose(ctx, cmdBytes); err != nil {
		if err == raft.ErrNotLeader {
			api.respondNotLeader(w)
			return
		}
		api.respondError(w, http.StatusInternalServerError, "Failed to ack task", "RAFT_ERROR")
		return
	}

	api.respondJSON(w, http.StatusOK, map[string]string{"status": "acknowledged"})
}

func (api *HTTPAPI) nackTask(w http.ResponseWriter, r *http.Request, taskID string) {
	if !api.raftNode.IsLeader() {
		api.respondNotLeader(w)
		return
	}

	var req NackRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		api.respondError(w, http.StatusBadRequest, "Invalid request body", "INVALID_REQUEST")
		return
	}

	// Validate lease
	if !api.queue.ValidateLease(taskID, req.WorkerID) {
		api.respondError(w, http.StatusConflict, "Lease not held or expired", "LEASE_INVALID")
		return
	}

	// Create and submit NACK command
	cmd := queue.NewNackCommand(taskID, req.WorkerID, req.Reason)
	cmdBytes, _ := json.Marshal(cmd)

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	if err := api.raftNode.Propose(ctx, cmdBytes); err != nil {
		if err == raft.ErrNotLeader {
			api.respondNotLeader(w)
			return
		}
		api.respondError(w, http.StatusInternalServerError, "Failed to nack task", "RAFT_ERROR")
		return
	}

	api.respondJSON(w, http.StatusOK, map[string]string{"status": "failed", "will_retry": "true"})
}

func (api *HTTPAPI) handleHealth(w http.ResponseWriter, r *http.Request) {
	stats := api.raftNode.Stats()

	resp := HealthResponse{
		Status:    "healthy",
		NodeID:    stats.ID,
		IsLeader:  api.raftNode.IsLeader(),
		RaftState: stats.State,
	}

	api.respondJSON(w, http.StatusOK, resp)
}

func (api *HTTPAPI) handleStats(w http.ResponseWriter, r *http.Request) {
	resp := StatsResponse{
		Queue: api.queue.Stats(),
		Raft:  api.raftNode.Stats(),
	}

	api.respondJSON(w, http.StatusOK, resp)
}

func (api *HTTPAPI) handleRaftStats(w http.ResponseWriter, r *http.Request) {
	api.respondJSON(w, http.StatusOK, api.raftNode.Stats())
}

// --- Helper methods ---

func (api *HTTPAPI) respondJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func (api *HTTPAPI) respondError(w http.ResponseWriter, status int, message, code string) {
	api.respondJSON(w, status, ErrorResponse{
		Error: message,
		Code:  code,
	})
}

func (api *HTTPAPI) respondNotLeader(w http.ResponseWriter) {
	leaderID := api.raftNode.LeaderID()
	api.respondJSON(w, http.StatusServiceUnavailable, ErrorResponse{
		Error:  "Not the leader",
		Code:   "NOT_LEADER",
		Leader: leaderID,
	})
}

func findChar(s string, c byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == c {
			return i
		}
	}
	return -1
}

// loggingMiddleware logs HTTP requests
func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Wrap response writer to capture status code
		wrapped := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		next.ServeHTTP(wrapped, r)

		log.Debug().
			Str("method", r.Method).
			Str("path", r.URL.Path).
			Int("status", wrapped.statusCode).
			Dur("duration", time.Since(start)).
			Msg("HTTP request")
	})
}

type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}
