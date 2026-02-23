// Package client provides a Go SDK for interacting with the dqueue service.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Client is the dqueue client SDK
type Client struct {
	baseURL    string
	httpClient *http.Client
	workerID   string
}

// Config holds client configuration
type Config struct {
	// BaseURL is the URL of the dqueue node (e.g., "http://localhost:8080")
	BaseURL string

	// WorkerID is the unique identifier for this worker
	WorkerID string

	// Timeout is the HTTP request timeout
	Timeout time.Duration
}

// New creates a new dqueue client
func New(cfg Config) *Client {
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}

	return &Client{
		baseURL:  cfg.BaseURL,
		workerID: cfg.WorkerID,
		httpClient: &http.Client{
			Timeout: cfg.Timeout,
		},
	}
}

// Task represents a task from the queue
type Task struct {
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	State          string          `json:"state"`
	Priority       int             `json:"priority"`
	RetryCount     int             `json:"retry_count"`
	MaxRetries     int             `json:"max_retries"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	LeasedAt       *time.Time      `json:"leased_at,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	WorkerID       string          `json:"worker_id,omitempty"`
}

// EnqueueOptions are options for enqueueing a task
type EnqueueOptions struct {
	Priority       int
	MaxRetries     int
	IdempotencyKey string
}

// Enqueue adds a new task to the queue
func (c *Client) Enqueue(ctx context.Context, taskType string, payload interface{}, opts *EnqueueOptions) (string, error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("failed to marshal payload: %w", err)
	}

	reqBody := map[string]interface{}{
		"type":    taskType,
		"payload": json.RawMessage(payloadBytes),
	}

	if opts != nil {
		if opts.Priority != 0 {
			reqBody["priority"] = opts.Priority
		}
		if opts.MaxRetries != 0 {
			reqBody["max_retries"] = opts.MaxRetries
		}
		if opts.IdempotencyKey != "" {
			reqBody["idempotency_key"] = opts.IdempotencyKey
		}
	}

	var resp struct {
		TaskID string `json:"task_id"`
	}

	if err := c.post(ctx, "/tasks", reqBody, &resp); err != nil {
		return "", err
	}

	return resp.TaskID, nil
}

// Lease acquires a task for processing
func (c *Client) Lease(ctx context.Context) (*Task, error) {
	reqBody := map[string]string{
		"worker_id": c.workerID,
	}

	var task Task
	if err := c.post(ctx, "/tasks/lease", reqBody, &task); err != nil {
		return nil, err
	}

	return &task, nil
}

// Ack acknowledges successful task completion
func (c *Client) Ack(ctx context.Context, taskID string) error {
	reqBody := map[string]string{
		"worker_id": c.workerID,
	}

	return c.post(ctx, fmt.Sprintf("/tasks/%s/ack", taskID), reqBody, nil)
}

// Nack reports task failure (will be retried if retries remaining)
func (c *Client) Nack(ctx context.Context, taskID string, reason string) error {
	reqBody := map[string]string{
		"worker_id": c.workerID,
		"reason":    reason,
	}

	return c.post(ctx, fmt.Sprintf("/tasks/%s/nack", taskID), reqBody, nil)
}

// GetTask retrieves a task by ID
func (c *Client) GetTask(ctx context.Context, taskID string) (*Task, error) {
	var task Task
	if err := c.get(ctx, fmt.Sprintf("/tasks/%s", taskID), &task); err != nil {
		return nil, err
	}
	return &task, nil
}

// Health checks if the node is healthy
func (c *Client) Health(ctx context.Context) (bool, error) {
	var resp struct {
		Status string `json:"status"`
	}

	if err := c.get(ctx, "/health", &resp); err != nil {
		return false, err
	}

	return resp.Status == "healthy", nil
}

// Stats returns queue and raft statistics
func (c *Client) Stats(ctx context.Context) (map[string]interface{}, error) {
	var stats map[string]interface{}
	if err := c.get(ctx, "/stats", &stats); err != nil {
		return nil, err
	}
	return stats, nil
}

// Error types
type APIError struct {
	StatusCode int
	Code       string
	Message    string
	Leader     string // For NOT_LEADER errors
}

func (e *APIError) Error() string {
	return fmt.Sprintf("%s: %s (status %d)", e.Code, e.Message, e.StatusCode)
}

// IsNotLeader returns true if the error indicates the node is not the leader
func IsNotLeader(err error) bool {
	if apiErr, ok := err.(*APIError); ok {
		return apiErr.Code == "NOT_LEADER"
	}
	return false
}

// IsNoTasksAvailable returns true if no tasks are available
func IsNoTasksAvailable(err error) bool {
	if apiErr, ok := err.(*APIError); ok {
		return apiErr.Code == "NO_TASKS"
	}
	return false
}

// Internal HTTP helpers

func (c *Client) post(ctx context.Context, path string, body interface{}, result interface{}) error {
	bodyBytes, err := json.Marshal(body)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+path, bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	return c.do(req, result)
}

func (c *Client) get(ctx context.Context, path string, result interface{}) error {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+path, nil)
	if err != nil {
		return err
	}

	return c.do(req, result)
}

func (c *Client) do(req *http.Request, result interface{}) error {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	if resp.StatusCode >= 400 {
		var errResp struct {
			Error  string `json:"error"`
			Code   string `json:"code"`
			Leader string `json:"leader"`
		}
		json.Unmarshal(body, &errResp)

		return &APIError{
			StatusCode: resp.StatusCode,
			Code:       errResp.Code,
			Message:    errResp.Error,
			Leader:     errResp.Leader,
		}
	}

	if result != nil && len(body) > 0 {
		return json.Unmarshal(body, result)
	}

	return nil
}
