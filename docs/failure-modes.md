# Failure Modes

This document describes how DQueue handles various failure scenarios.

## Leader Failure

**Scenario**: The leader node crashes or becomes unreachable.

**What Happens**:
1. Followers stop receiving heartbeats
2. Election timeout expires (150-300ms)
3. A follower becomes candidate and requests votes
4. New leader elected after receiving majority votes
5. New leader resumes accepting client requests

**Recovery Time**: 2-5 seconds typically

**Data Loss**: None. All committed entries are replicated to majority before acknowledgment.

**Client Impact**:
- In-flight requests may timeout or receive errors
- Clients should retry with backoff
- New requests succeed after election

**Demo**: `./scripts/demo-failover.sh`

## Follower Failure

**Scenario**: A follower node crashes.

**What Happens**:
1. Leader notices follower not responding
2. Leader continues with remaining nodes
3. As long as majority alive, operations continue
4. When follower restarts, it catches up via AppendEntries

**Data Loss**: None

**Client Impact**: None (clients talk to leader)

## Worker Failure

**Scenario**: A worker crashes while processing a task.

**What Happens**:
1. Worker had acquired a lease (visibility timeout) on the task
2. Worker crashes without ACKing
3. Lease expires after timeout (default 30s)
4. Task returns to PENDING state
5. Another worker can lease and process the task

**Data Loss**: None

**Duplicate Processing**: Possible. The failed worker may have partially processed the task. This is the nature of at-least-once delivery.

**Mitigation**:
- Make task handlers idempotent
- Use idempotency keys for deduplication

## Network Partition

**Scenario**: Network splits the cluster into two groups.

**What Happens**:

### Majority Partition (has leader or can elect one)
- Continues accepting requests
- Commits require majority (which it has)
- Operations succeed normally

### Minority Partition
- Cannot elect leader (no majority)
- If had leader, leader steps down
- Requests fail or timeout
- Leases expire, tasks return to pending

**When Healed**:
1. Minority nodes rejoin cluster
2. Log entries replicated to bring them up to date
3. System returns to normal operation

**Data Loss**: None for committed entries

## Disk Full

**Scenario**: Node's disk fills up.

**What Happens**:
1. WAL writes fail
2. Node cannot accept new entries
3. If leader, should step down
4. If follower, falls behind and catches up when space available

**Mitigation**:
- Monitor disk usage
- Configure log compaction (snapshots)
- Set up alerts

## Clock Skew

**Scenario**: System clocks are significantly out of sync.

**Impact on Raft**: None. Raft uses logical clocks (terms), not wall clocks.

**Impact on Leases**:
- Lease expiry uses local time
- Significant skew could cause early/late expiry
- But lease is leader-local, so only leader's clock matters

**Mitigation**: Use NTP to keep clocks synchronized.

## Slow Node

**Scenario**: One node is significantly slower than others.

**What Happens**:
- Raft tolerates slow nodes
- Commit only needs majority, so one slow node doesn't block
- Slow node catches up asynchronously

**If Leader is Slow**:
- Heartbeats may be delayed
- If delayed beyond election timeout, followers start election
- Faster node becomes leader

## Message Reordering

**Scenario**: Network delivers messages out of order.

**What Happens**:
- Raft handles this correctly
- Each RPC includes term number
- Stale messages rejected based on term
- Log matching ensures consistency

## Message Loss

**Scenario**: Network drops messages.

**What Happens**:
- RPCs timeout and are retried
- Leader continuously retries AppendEntries
- Heartbeats ensure followers eventually catch up

## Duplicate Messages

**Scenario**: Network delivers the same message multiple times.

**What Happens**:
- Raft handles this correctly
- Duplicate AppendEntries are idempotent
- Log entries at same index/term are ignored
- Votes are per-term, so duplicate RequestVote is safe

## Split Brain (Prevented)

**Scenario**: Two nodes both think they're leader.

**Why It Can't Happen**:
1. Leader election requires majority vote
2. Only one node can get majority
3. If network heals after partition, term numbers ensure only one leader
4. Node with lower term steps down

## Task Stuck in LEASED State

**Scenario**: Task remains in LEASED state indefinitely.

**What Happens**:
- Scheduler runs every second
- Checks for expired leases
- Returns expired tasks to PENDING
- Worker can retry

**If Scheduler Fails**:
- New leader starts its own scheduler
- Leases from old leader expire naturally

## Dead-Letter Accumulation

**Scenario**: Tasks keep failing and accumulating in dead-letter.

**Mitigation**:
- Monitor dead-letter queue size
- Set up alerts
- Investigate and fix failing tasks
- Implement dead-letter reprocessing if needed

## Summary Table

| Failure | Impact | Recovery Time | Data Loss |
|---------|--------|---------------|-----------|
| Leader failure | New election | 2-5s | None |
| Follower failure | None (if majority alive) | Automatic | None |
| Worker failure | Task reprocessed | Lease timeout | None* |
| Network partition | Minority fails | When healed | None |
| Disk full | Node stops | Manual | None |
| Slow node | Tolerates | Automatic | None |

*Task may be processed more than once (at-least-once delivery)
