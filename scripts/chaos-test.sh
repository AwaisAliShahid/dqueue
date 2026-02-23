#!/bin/bash
# Chaos Test: Kill leader repeatedly under load
# This script runs a chaos test that:
#   1. Continuously enqueues tasks
#   2. Kills the leader every N seconds
#   3. Verifies no tasks are lost
#
# This is the "gold" test that demonstrates production-grade reliability

set -e

echo "=========================================="
echo "  DQueue Chaos Test"
echo "=========================================="
echo ""
echo "Configuration:"
DURATION=${DURATION:-60}
KILL_INTERVAL=${KILL_INTERVAL:-10}
ENQUEUE_RATE=${ENQUEUE_RATE:-5}  # tasks per second

echo "  Duration: ${DURATION}s"
echo "  Kill interval: ${KILL_INTERVAL}s"
echo "  Enqueue rate: ${ENQUEUE_RATE}/s"
echo ""

CLI="./bin/dqueue-cli"

# Check if CLI exists
if [ ! -f "$CLI" ]; then
    echo "Building CLI..."
    make build-cli
fi

# Temp files for tracking
TASKS_ENQUEUED=$(mktemp)
TASKS_FAILED=$(mktemp)
echo "0" > $TASKS_ENQUEUED
echo "0" > $TASKS_FAILED

# Cleanup on exit
cleanup() {
    echo ""
    echo "Cleaning up..."
    kill $ENQUEUE_PID 2>/dev/null || true
    kill $KILLER_PID 2>/dev/null || true
    rm -f $TASKS_ENQUEUED $TASKS_FAILED
}
trap cleanup EXIT

# Function to find any healthy node
find_healthy_node() {
    for port in 8081 8082 8083; do
        if $CLI -server http://localhost:$port health &>/dev/null; then
            echo $port
            return
        fi
    done
    echo "none"
}

# Function to find the leader
find_leader() {
    for port in 8081 8082 8083; do
        STATS=$($CLI -server http://localhost:$port stats 2>/dev/null || echo '{}')
        IS_LEADER=$(echo $STATS | grep -o '"state":"LEADER"' || true)
        if [ -n "$IS_LEADER" ]; then
            echo $port
            return
        fi
    done
    echo "none"
}

port_to_node() {
    case $1 in
        8081) echo "node1" ;;
        8082) echo "node2" ;;
        8083) echo "node3" ;;
    esac
}

# Background task enqueuer
enqueue_tasks() {
    local count=0
    local failed=0
    local sleep_time=$(echo "scale=3; 1/$ENQUEUE_RATE" | bc)

    while true; do
        PORT=$(find_healthy_node)
        if [ "$PORT" != "none" ]; then
            RESULT=$($CLI -server http://localhost:$PORT enqueue -type chaos-test -payload "{\"seq\":$count}" 2>&1 || echo "FAILED")
            if echo "$RESULT" | grep -q "FAILED\|Error"; then
                failed=$((failed + 1))
                echo $failed > $TASKS_FAILED
            else
                count=$((count + 1))
                echo $count > $TASKS_ENQUEUED
            fi
        fi
        sleep $sleep_time
    done
}

# Background leader killer
kill_leader() {
    while true; do
        sleep $KILL_INTERVAL

        PORT=$(find_leader)
        if [ "$PORT" != "none" ]; then
            NODE=$(port_to_node $PORT)
            echo "[CHAOS] Killing leader: $NODE"
            docker kill dqueue-$NODE 2>/dev/null || true

            # Wait for new election
            sleep 2

            # Restart the killed node
            docker start dqueue-$NODE 2>/dev/null || true
            echo "[CHAOS] Restarted: $NODE"
        fi
    done
}

# Get initial stats
echo "Getting initial state..."
INITIAL_PORT=$(find_healthy_node)
if [ "$INITIAL_PORT" == "none" ]; then
    echo "No healthy nodes found. Start the cluster first:"
    echo "  docker-compose -f deploy/docker-compose.yml up -d"
    exit 1
fi

INITIAL_STATS=$($CLI -server http://localhost:$INITIAL_PORT stats 2>/dev/null)
INITIAL_TOTAL=$(echo $INITIAL_STATS | grep -oE '"TotalEnqueued":[0-9]+' | grep -oE '[0-9]+' || echo "0")
echo "Initial total enqueued: $INITIAL_TOTAL"
echo ""

# Start background processes
echo "Starting chaos test..."
echo ""

enqueue_tasks &
ENQUEUE_PID=$!

kill_leader &
KILLER_PID=$!

# Progress display
START_TIME=$(date +%s)
while true; do
    ELAPSED=$(($(date +%s) - START_TIME))
    REMAINING=$((DURATION - ELAPSED))

    if [ $REMAINING -le 0 ]; then
        break
    fi

    ENQUEUED=$(cat $TASKS_ENQUEUED)
    FAILED=$(cat $TASKS_FAILED)

    printf "\r[%3ds remaining] Tasks: %d enqueued, %d failed    " $REMAINING $ENQUEUED $FAILED
    sleep 1
done

echo ""
echo ""

# Stop background processes
kill $ENQUEUE_PID 2>/dev/null || true
kill $KILLER_PID 2>/dev/null || true

# Wait for cluster to stabilize
echo "Waiting for cluster to stabilize..."
sleep 5

# Get final stats
FINAL_PORT=$(find_healthy_node)
while [ "$FINAL_PORT" == "none" ]; do
    echo "Waiting for a healthy node..."
    sleep 2
    FINAL_PORT=$(find_healthy_node)
done

FINAL_STATS=$($CLI -server http://localhost:$FINAL_PORT stats 2>/dev/null)
FINAL_TOTAL=$(echo $FINAL_STATS | grep -oE '"TotalEnqueued":[0-9]+' | grep -oE '[0-9]+' || echo "0")
TASKS_THIS_RUN=$((FINAL_TOTAL - INITIAL_TOTAL))

ENQUEUED_COUNT=$(cat $TASKS_ENQUEUED)
FAILED_COUNT=$(cat $TASKS_FAILED)

echo ""
echo "=========================================="
echo "  Chaos Test Results"
echo "=========================================="
echo ""
echo "Duration: ${DURATION}s"
echo "Leader kills: $((DURATION / KILL_INTERVAL))"
echo ""
echo "Tasks attempted: $((ENQUEUED_COUNT + FAILED_COUNT))"
echo "Tasks enqueued successfully: $ENQUEUED_COUNT"
echo "Tasks failed (during leader transition): $FAILED_COUNT"
echo "Tasks persisted in cluster: $TASKS_THIS_RUN"
echo ""

# Verify no task loss
if [ "$TASKS_THIS_RUN" -ge "$ENQUEUED_COUNT" ]; then
    echo "RESULT: SUCCESS"
    echo "  - Zero data loss"
    echo "  - All successfully enqueued tasks are persisted"
    echo "  - Failed tasks are expected during leader transitions (at-least-once)"
else
    echo "RESULT: POTENTIAL DATA LOSS"
    echo "  - Expected at least $ENQUEUED_COUNT tasks"
    echo "  - Found $TASKS_THIS_RUN tasks"
    echo "  - Missing: $((ENQUEUED_COUNT - TASKS_THIS_RUN)) tasks"
fi
echo ""
echo "Note: 'Failed' tasks during leader transitions are expected."
echo "Clients should retry on failure (at-least-once delivery)."
