package client

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
)

// TaskHandler is a function that processes a task
// Return nil for success, non-nil error for failure (will trigger retry)
type TaskHandler func(ctx context.Context, task *Task) error

// Worker is a task processor that polls for tasks and executes handlers
type Worker struct {
	client       *Client
	handlers     map[string]TaskHandler
	pollInterval time.Duration
	concurrency  int

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// WorkerConfig holds worker configuration
type WorkerConfig struct {
	// Client is the dqueue client
	Client *Client

	// PollInterval is how often to poll for new tasks
	PollInterval time.Duration

	// Concurrency is the number of concurrent task processors
	Concurrency int
}

// NewWorker creates a new worker instance
func NewWorker(cfg WorkerConfig) *Worker {
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 1 * time.Second
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 1
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Worker{
		client:       cfg.Client,
		handlers:     make(map[string]TaskHandler),
		pollInterval: cfg.PollInterval,
		concurrency:  cfg.Concurrency,
		ctx:          ctx,
		cancel:       cancel,
	}
}

// Handle registers a handler for a task type
func (w *Worker) Handle(taskType string, handler TaskHandler) {
	w.handlers[taskType] = handler
}

// Start begins processing tasks
func (w *Worker) Start() {
	log.Info().
		Int("concurrency", w.concurrency).
		Int("handlers", len(w.handlers)).
		Msg("Worker starting")

	for i := 0; i < w.concurrency; i++ {
		w.wg.Add(1)
		go w.processLoop(i)
	}
}

// Stop gracefully stops the worker
func (w *Worker) Stop() {
	log.Info().Msg("Worker stopping...")
	w.cancel()
	w.wg.Wait()
	log.Info().Msg("Worker stopped")
}

// Wait blocks until the worker is stopped
func (w *Worker) Wait() {
	w.wg.Wait()
}

func (w *Worker) processLoop(workerNum int) {
	defer w.wg.Done()

	for {
		select {
		case <-w.ctx.Done():
			return
		default:
			if err := w.processOne(workerNum); err != nil {
				if !IsNoTasksAvailable(err) {
					log.Warn().Err(err).Int("worker", workerNum).Msg("Error processing task")
				}
			}
		}

		// Wait before polling again
		select {
		case <-w.ctx.Done():
			return
		case <-time.After(w.pollInterval):
		}
	}
}

func (w *Worker) processOne(workerNum int) error {
	// Lease a task
	task, err := w.client.Lease(w.ctx)
	if err != nil {
		return err
	}

	logger := log.With().
		Str("task_id", task.ID).
		Str("task_type", task.Type).
		Int("worker", workerNum).
		Logger()

	logger.Info().Msg("Leased task")

	// Find handler
	handler, ok := w.handlers[task.Type]
	if !ok {
		// No handler - nack with reason
		logger.Warn().Msg("No handler registered for task type")
		return w.client.Nack(w.ctx, task.ID, fmt.Sprintf("no handler for task type: %s", task.Type))
	}

	// Execute handler with panic recovery
	start := time.Now()
	err = w.executeWithRecovery(handler, task)
	duration := time.Since(start)

	if err != nil {
		// Handler returned error - nack
		logger.Warn().
			Err(err).
			Dur("duration", duration).
			Msg("Task failed")
		return w.client.Nack(w.ctx, task.ID, err.Error())
	}

	// Success - ack
	if err := w.client.Ack(w.ctx, task.ID); err != nil {
		logger.Error().Err(err).Msg("Failed to ack task")
		return err
	}

	logger.Info().
		Dur("duration", duration).
		Msg("Task completed")

	return nil
}

func (w *Worker) executeWithRecovery(handler TaskHandler, task *Task) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()

	return handler(w.ctx, task)
}

// Simple example handlers

// PrintHandler is a simple handler that prints task payload
func PrintHandler(ctx context.Context, task *Task) error {
	var payload map[string]interface{}
	if err := json.Unmarshal(task.Payload, &payload); err != nil {
		return err
	}

	log.Info().
		Str("task_id", task.ID).
		Interface("payload", payload).
		Msg("Processing task")

	// Simulate work
	time.Sleep(100 * time.Millisecond)

	return nil
}
