// Steady-state end-to-end test: enqueue at a fixed arrival rate (open model, so k6 does
// not slow down when the API does) while the workers drain the queue.
//
//   RATE=2000 DURATION=60s JOB_TYPE=noop ./loadtest/run.sh steady
//
// k6 measures the enqueue side (HTTP throughput + latency). run.sh then reads the
// worker side (processed jobs/s, end-to-end p99) from the jobs table.
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = parseInt(__ENV.RATE || '1000');
const DURATION = __ENV.DURATION || '60s';
const JOB_TYPE = __ENV.JOB_TYPE || 'noop';
const SLEEP_MS = parseInt(__ENV.SLEEP_MS || '10');

const enqueued = new Counter('jobs_enqueued');

export const options = {
  discardResponseBodies: true,
  scenarios: {
    enqueue: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.min(Math.max(RATE / 4, 50), 1000),
      maxVUs: Math.min(RATE, 3000),
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.001'],
    http_req_duration: ['p(99)<250'],
    dropped_iterations: ['count<' + Math.ceil(RATE * 0.01)], // under 1% of the offered load dropped
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const params = { headers: { 'Content-Type': 'application/json' }, tags: { name: 'POST /jobs' } };

export default function () {
  const payload = JOB_TYPE === 'sleep' ? { ms: SLEEP_MS } : {};
  const res = http.post(`${BASE_URL}/jobs`, JSON.stringify({ type: JOB_TYPE, payload }), params);
  if (check(res, { 'status is 201': (r) => r.status === 201 })) enqueued.add(1);
}
