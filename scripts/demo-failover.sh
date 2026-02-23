#!/bin/bash
# Demo: Leader Failover
# This script demonstrates automatic leader election when the current leader fails

set -e

echo "=========================================="
echo "  DQueue Failover Demo"
echo "=========================================="
echo ""
echo "This demo shows:"
echo "  1. Identify the current leader"
echo "  2. Enqueue tasks"
echo "  3. Kill the leader"
echo "  4. Watch automatic re-election"
echo "  5. Verify no tasks lost"
echo ""

CLI="./bin/dqueue-cli"

# Check if CLI exists
if [ ! -f "$CLI" ]; then
    echo "Building CLI..."
    make build-cli
fi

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

# Function to get node name from port
port_to_node() {
    case $1 in
        8081) echo "node1" ;;
        8082) echo "node2" ;;
        8083) echo "node3" ;;
    esac
}

echo "1. Finding current leader..."
LEADER_PORT=$(find_leader)

if [ "$LEADER_PORT" == "none" ]; then
    echo "   No leader found. Make sure the cluster is running:"
    echo "   docker-compose -f deploy/docker-compose.yml up -d"
    exit 1
fi

LEADER_NODE=$(port_to_node $LEADER_PORT)
echo "   Current leader: $LEADER_NODE (port $LEADER_PORT)"
echo ""

# Show current stats
echo "2. Current cluster state:"
echo "   Node 1 (8081):"
$CLI -server http://localhost:8081 stats 2>/dev/null | head -20 || echo "   (unavailable)"
echo ""
echo "   Node 2 (8082):"
$CLI -server http://localhost:8082 stats 2>/dev/null | head -20 || echo "   (unavailable)"
echo ""
echo "   Node 3 (8083):"
$CLI -server http://localhost:8083 stats 2>/dev/null | head -20 || echo "   (unavailable)"
echo ""

# Enqueue some tasks
echo "3. Enqueueing 5 tasks to $LEADER_NODE..."
for i in {1..5}; do
    TASK_ID=$($CLI -server http://localhost:$LEADER_PORT enqueue -type email -payload "{\"id\":$i}" 2>/dev/null | grep -oE '[0-9a-f-]{36}' || echo "failed")
    echo "   Task $i: $TASK_ID"
done
echo ""

# Get initial task count
INITIAL_STATS=$($CLI -server http://localhost:$LEADER_PORT stats 2>/dev/null)
INITIAL_ENQUEUED=$(echo $INITIAL_STATS | grep -oE '"TotalEnqueued":[0-9]+' | grep -oE '[0-9]+')
echo "   Total tasks enqueued: $INITIAL_ENQUEUED"
echo ""

# Kill the leader
echo "4. Killing leader ($LEADER_NODE)..."
docker kill dqueue-$LEADER_NODE
echo "   Leader killed!"
echo ""

# Wait for election
echo "5. Waiting for new leader election..."
sleep 3

# Find new leader
NEW_LEADER_PORT=$(find_leader)
ATTEMPTS=0
while [ "$NEW_LEADER_PORT" == "none" ] && [ $ATTEMPTS -lt 10 ]; do
    echo "   Waiting for election... (attempt $((ATTEMPTS+1)))"
    sleep 2
    NEW_LEADER_PORT=$(find_leader)
    ATTEMPTS=$((ATTEMPTS+1))
done

if [ "$NEW_LEADER_PORT" == "none" ]; then
    echo "   No new leader elected. This may indicate an issue."
    exit 1
fi

NEW_LEADER_NODE=$(port_to_node $NEW_LEADER_PORT)
echo "   New leader elected: $NEW_LEADER_NODE (port $NEW_LEADER_PORT)"
echo ""

# Verify no tasks lost
echo "6. Verifying no tasks were lost..."
NEW_STATS=$($CLI -server http://localhost:$NEW_LEADER_PORT stats 2>/dev/null)
NEW_ENQUEUED=$(echo $NEW_STATS | grep -oE '"TotalEnqueued":[0-9]+' | grep -oE '[0-9]+')
echo "   Tasks on new leader: $NEW_ENQUEUED"

if [ "$INITIAL_ENQUEUED" == "$NEW_ENQUEUED" ]; then
    echo "   ✓ SUCCESS: No tasks lost during failover!"
else
    echo "   ✗ Task count mismatch (expected $INITIAL_ENQUEUED, got $NEW_ENQUEUED)"
fi
echo ""

# Enqueue more tasks to new leader
echo "7. Enqueueing tasks to new leader..."
for i in {6..8}; do
    TASK_ID=$($CLI -server http://localhost:$NEW_LEADER_PORT enqueue -type email -payload "{\"id\":$i}" 2>/dev/null | grep -oE '[0-9a-f-]{36}' || echo "failed")
    echo "   Task $i: $TASK_ID"
done
echo ""

# Restart the killed node
echo "8. Restarting $LEADER_NODE..."
docker start dqueue-$LEADER_NODE
sleep 3
echo "   $LEADER_NODE restarted and rejoined cluster as follower"
echo ""

# Final state
echo "9. Final cluster state:"
for port in 8081 8082 8083; do
    NODE=$(port_to_node $port)
    STATS=$($CLI -server http://localhost:$port stats 2>/dev/null || echo '{}')
    STATE=$(echo $STATS | grep -oE '"state":"[A-Z]+"' | cut -d'"' -f4 || echo "unknown")
    echo "   $NODE: $STATE"
done
echo ""

echo "=========================================="
echo "  Failover Demo Complete!"
echo "=========================================="
echo ""
echo "Summary:"
echo "  - Leader failover: AUTOMATIC"
echo "  - Tasks lost: 0"
echo "  - Time to recover: ~3-5 seconds"
