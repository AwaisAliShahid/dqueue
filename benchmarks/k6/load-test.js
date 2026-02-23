// k6 load test for DQueue
// Run with: k6 run benchmarks/k6/load-test.js

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// Custom metrics
const enqueueSuccess = new Counter('enqueue_success');
const enqueueFailed = new Counter('enqueue_failed');
const enqueueLatency = new Trend('enqueue_latency', true);
const successRate = new Rate('success_rate');

// Configuration
const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';

export const options = {
  scenarios: {
    // Ramp up load
    enqueue_load: {
      executor: 'ramping-vus',
      startVUs: 1,
      stages: [
        { duration: '30s', target: 10 },  // Ramp up to 10 VUs
        { duration: '1m', target: 10 },   // Stay at 10 VUs
        { duration: '30s', target: 50 },  // Ramp up to 50 VUs
        { duration: '1m', target: 50 },   // Stay at 50 VUs
        { duration: '30s', target: 0 },   // Ramp down
      ],
      gracefulRampDown: '10s',
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<500'],     // 95% of requests under 500ms
    success_rate: ['rate>0.95'],          // 95% success rate
  },
};

export default function () {
  // Enqueue a task
  const payload = JSON.stringify({
    type: 'benchmark',
    payload: {
      iteration: __ITER,
      vu: __VU,
      timestamp: Date.now(),
    },
    priority: Math.floor(Math.random() * 10),
  });

  const params = {
    headers: {
      'Content-Type': 'application/json',
    },
  };

  const startTime = Date.now();
  const res = http.post(`${BASE_URL}/tasks`, payload, params);
  const latency = Date.now() - startTime;

  enqueueLatency.add(latency);

  const success = check(res, {
    'status is 201': (r) => r.status === 201,
    'has task_id': (r) => {
      try {
        const body = JSON.parse(r.body);
        return body.task_id !== undefined;
      } catch {
        return false;
      }
    },
  });

  if (success) {
    enqueueSuccess.add(1);
    successRate.add(1);
  } else {
    enqueueFailed.add(1);
    successRate.add(0);

    // Log failures for debugging
    if (res.status !== 201) {
      console.log(`Failed request: status=${res.status}, body=${res.body}`);
    }
  }

  // Small delay between requests
  sleep(0.1);
}

export function handleSummary(data) {
  const totalRequests = data.metrics.http_reqs.values.count;
  const successCount = data.metrics.enqueue_success?.values?.count || 0;
  const failedCount = data.metrics.enqueue_failed?.values?.count || 0;
  const p50 = data.metrics.http_req_duration.values['p(50)'];
  const p95 = data.metrics.http_req_duration.values['p(95)'];
  const p99 = data.metrics.http_req_duration.values['p(99)'];

  const summary = `
================================================================================
DQueue Benchmark Results
================================================================================

Total Requests:  ${totalRequests}
Successful:      ${successCount}
Failed:          ${failedCount}
Success Rate:    ${((successCount / totalRequests) * 100).toFixed(2)}%

Latency:
  p50: ${p50.toFixed(2)}ms
  p95: ${p95.toFixed(2)}ms
  p99: ${p99.toFixed(2)}ms

Throughput: ${(totalRequests / (data.state.testRunDurationMs / 1000)).toFixed(2)} req/s
================================================================================
`;

  console.log(summary);

  return {
    'stdout': summary,
    'benchmarks/results.json': JSON.stringify(data, null, 2),
  };
}
