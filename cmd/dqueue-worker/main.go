package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AwaisAliShahid/dqueue/pkg/client"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	// Parse flags
	serverURL := flag.String("server", "http://localhost:8080", "dqueue server URL")
	workerID := flag.String("id", "", "Worker ID (auto-generated if not provided)")
	concurrency := flag.Int("concurrency", 1, "Number of concurrent workers")
	pollInterval := flag.Duration("poll-interval", 1*time.Second, "Poll interval for new tasks")
	flag.Parse()

	// Setup logging
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	// Generate worker ID if not provided
	if *workerID == "" {
		*workerID = fmt.Sprintf("worker-%s", uuid.New().String()[:8])
	}

	log.Info().
		Str("worker_id", *workerID).
		Str("server", *serverURL).
		Int("concurrency", *concurrency).
		Msg("Starting dqueue worker")

	// Create client
	c := client.New(client.Config{
		BaseURL:  *serverURL,
		WorkerID: *workerID,
		Timeout:  30 * time.Second,
	})

	// Check server health
	healthy, err := c.Health(context.Background())
	if err != nil || !healthy {
		log.Warn().Err(err).Msg("Server may not be healthy")
	}

	// Create worker
	worker := client.NewWorker(client.WorkerConfig{
		Client:       c,
		PollInterval: *pollInterval,
		Concurrency:  *concurrency,
	})

	// Register handlers for different task types
	worker.Handle("email", handleEmail)
	worker.Handle("notification", handleNotification)
	worker.Handle("process-image", handleProcessImage)
	worker.Handle("default", handleDefault)

	// Start worker
	worker.Start()

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Info().Msg("Shutting down worker...")
	worker.Stop()
	log.Info().Msg("Worker shutdown complete")
}

// Example task handlers

type EmailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

func handleEmail(ctx context.Context, task *client.Task) error {
	var payload EmailPayload
	if err := json.Unmarshal(task.Payload, &payload); err != nil {
		return fmt.Errorf("invalid email payload: %w", err)
	}

	log.Info().
		Str("task_id", task.ID).
		Str("to", payload.To).
		Str("subject", payload.Subject).
		Msg("Sending email")

	// Simulate sending email
	time.Sleep(200 * time.Millisecond)

	log.Info().
		Str("task_id", task.ID).
		Msg("Email sent successfully")

	return nil
}

type NotificationPayload struct {
	UserID  string `json:"user_id"`
	Message string `json:"message"`
}

func handleNotification(ctx context.Context, task *client.Task) error {
	var payload NotificationPayload
	if err := json.Unmarshal(task.Payload, &payload); err != nil {
		return fmt.Errorf("invalid notification payload: %w", err)
	}

	log.Info().
		Str("task_id", task.ID).
		Str("user_id", payload.UserID).
		Str("message", payload.Message).
		Msg("Sending notification")

	// Simulate sending notification
	time.Sleep(100 * time.Millisecond)

	return nil
}

type ProcessImagePayload struct {
	ImageURL string `json:"image_url"`
	Width    int    `json:"width"`
	Height   int    `json:"height"`
}

func handleProcessImage(ctx context.Context, task *client.Task) error {
	var payload ProcessImagePayload
	if err := json.Unmarshal(task.Payload, &payload); err != nil {
		return fmt.Errorf("invalid process-image payload: %w", err)
	}

	log.Info().
		Str("task_id", task.ID).
		Str("image_url", payload.ImageURL).
		Int("width", payload.Width).
		Int("height", payload.Height).
		Msg("Processing image")

	// Simulate image processing
	time.Sleep(500 * time.Millisecond)

	log.Info().
		Str("task_id", task.ID).
		Msg("Image processed successfully")

	return nil
}

func handleDefault(ctx context.Context, task *client.Task) error {
	log.Info().
		Str("task_id", task.ID).
		Str("task_type", task.Type).
		RawJSON("payload", task.Payload).
		Msg("Processing task with default handler")

	// Simulate work
	time.Sleep(100 * time.Millisecond)

	return nil
}
