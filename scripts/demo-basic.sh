#!/bin/bash
# Demo: Basic task enqueue and processing
# This script demonstrates the basic workflow of the distributed task queue

set -e

LEADER_URL="${LEADER_URL:-http://localhost:8081}"
CLI="./bin/dqueue-cli"

echo "=========================================="
echo "  DQueue Basic Demo"
echo "=========================================="
echo ""

# Check if CLI exists
if [ ! -f "$CLI" ]; then
    echo "Building CLI..."
    make build-cli
fi

# Check server health
echo "1. Checking server health..."
$CLI -server $LEADER_URL health
echo ""

# Show initial stats
echo "2. Initial queue stats:"
$CLI -server $LEADER_URL stats
echo ""

# Enqueue some tasks
echo "3. Enqueueing tasks..."

echo "   - Enqueueing email task..."
TASK1=$($CLI -server $LEADER_URL enqueue -type email -payload '{"to":"user1@example.com","subject":"Welcome!","body":"Hello, welcome to our service!"}' | grep -oE '[0-9a-f-]{36}')
echo "     Task ID: $TASK1"

echo "   - Enqueueing notification task..."
TASK2=$($CLI -server $LEADER_URL enqueue -type notification -payload '{"user_id":"user123","message":"You have a new message"}' | grep -oE '[0-9a-f-]{36}')
echo "     Task ID: $TASK2"

echo "   - Enqueueing high-priority task..."
TASK3=$($CLI -server $LEADER_URL enqueue -type email -payload '{"to":"admin@example.com","subject":"Urgent Alert"}' -priority 100 | grep -oE '[0-9a-f-]{36}')
echo "     Task ID: $TASK3"

echo "   - Enqueueing with idempotency key..."
TASK4=$($CLI -server $LEADER_URL enqueue -type notification -payload '{"user_id":"user456"}' -idempotency-key "notif-user456-12345" | grep -oE '[0-9a-f-]{36}')
echo "     Task ID: $TASK4"

# Try to enqueue with same idempotency key (should return same task ID)
echo "   - Re-enqueueing with same idempotency key (should be idempotent)..."
TASK4_DUP=$($CLI -server $LEADER_URL enqueue -type notification -payload '{"user_id":"user456"}' -idempotency-key "notif-user456-12345" | grep -oE '[0-9a-f-]{36}')
echo "     Task ID: $TASK4_DUP"

if [ "$TASK4" == "$TASK4_DUP" ]; then
    echo "     ✓ Idempotency works! Same task ID returned."
else
    echo "     ✗ Idempotency failed - different task ID returned."
fi
echo ""

# Show stats after enqueueing
echo "4. Queue stats after enqueueing:"
$CLI -server $LEADER_URL stats
echo ""

# Get task details
echo "5. Task details for high-priority task:"
$CLI -server $LEADER_URL get $TASK3
echo ""

echo "=========================================="
echo "  Demo Complete!"
echo "=========================================="
echo ""
echo "Next steps:"
echo "  - Start a worker: ./bin/dqueue-worker --server $LEADER_URL"
echo "  - Watch tasks get processed"
echo "  - Run failover demo: ./scripts/demo-failover.sh"
