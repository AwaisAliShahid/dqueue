package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/AwaisAliShahid/dqueue/pkg/client"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	// Global flags
	serverURL := flag.String("server", "http://localhost:8080", "dqueue server URL")
	timeout := flag.Duration("timeout", 30*time.Second, "Request timeout")

	// Parse subcommand
	subcommand := os.Args[1]
	os.Args = os.Args[1:] // Shift args for subcommand parsing
	flag.Parse()

	c := client.New(client.Config{
		BaseURL:  *serverURL,
		WorkerID: "cli",
		Timeout:  *timeout,
	})

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	var err error
	switch subcommand {
	case "enqueue":
		err = cmdEnqueue(ctx, c, flag.Args())
	case "get":
		err = cmdGet(ctx, c, flag.Args())
	case "stats":
		err = cmdStats(ctx, c)
	case "health":
		err = cmdHealth(ctx, c)
	case "help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "Unknown command: %s\n", subcommand)
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`dqueue-cli - Command line tool for dqueue

Usage: dqueue-cli [global flags] <command> [command flags]

Global Flags:
  -server string    dqueue server URL (default "http://localhost:8080")
  -timeout duration Request timeout (default 30s)

Commands:
  enqueue   Enqueue a new task
  get       Get task by ID
  stats     Show queue and Raft statistics
  health    Check server health
  help      Show this help message

Examples:
  # Enqueue a task
  dqueue-cli enqueue -type email -payload '{"to":"user@example.com","subject":"Hello"}'

  # Enqueue with priority and idempotency key
  dqueue-cli enqueue -type email -payload '{"to":"user@example.com"}' -priority 10 -idempotency-key "email-123"

  # Get task status
  dqueue-cli get <task-id>

  # Show statistics
  dqueue-cli stats

  # Check health
  dqueue-cli health`)
}

func cmdEnqueue(ctx context.Context, c *client.Client, args []string) error {
	fs := flag.NewFlagSet("enqueue", flag.ExitOnError)
	taskType := fs.String("type", "", "Task type (required)")
	payload := fs.String("payload", "{}", "Task payload (JSON)")
	priority := fs.Int("priority", 0, "Task priority (higher = more urgent)")
	maxRetries := fs.Int("max-retries", 3, "Maximum retries")
	idempotencyKey := fs.String("idempotency-key", "", "Idempotency key for deduplication")
	fs.Parse(args)

	if *taskType == "" {
		return fmt.Errorf("task type is required (-type flag)")
	}

	// Validate payload is valid JSON
	var payloadData json.RawMessage
	if err := json.Unmarshal([]byte(*payload), &payloadData); err != nil {
		return fmt.Errorf("invalid JSON payload: %w", err)
	}

	opts := &client.EnqueueOptions{
		Priority:       *priority,
		MaxRetries:     *maxRetries,
		IdempotencyKey: *idempotencyKey,
	}

	taskID, err := c.Enqueue(ctx, *taskType, payloadData, opts)
	if err != nil {
		return err
	}

	fmt.Printf("Task enqueued: %s\n", taskID)
	return nil
}

func cmdGet(ctx context.Context, c *client.Client, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("task ID is required")
	}

	taskID := args[0]
	task, err := c.GetTask(ctx, taskID)
	if err != nil {
		return err
	}

	// Pretty print task
	data, _ := json.MarshalIndent(task, "", "  ")
	fmt.Println(string(data))
	return nil
}

func cmdStats(ctx context.Context, c *client.Client) error {
	stats, err := c.Stats(ctx)
	if err != nil {
		return err
	}

	data, _ := json.MarshalIndent(stats, "", "  ")
	fmt.Println(string(data))
	return nil
}

func cmdHealth(ctx context.Context, c *client.Client) error {
	healthy, err := c.Health(ctx)
	if err != nil {
		return err
	}

	if healthy {
		fmt.Println("healthy")
	} else {
		fmt.Println("unhealthy")
	}
	return nil
}
