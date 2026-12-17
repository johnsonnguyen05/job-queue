// Find the enqueue ceiling: increase the arrival rate in steps until latency or errors
// break down. Look at where http_req_duration p99 and dropped_iterations rise.
//
//   ./loadtest/run.sh ramp
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const shed = new Counter('shed_503');

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const PEAK = parseInt(__ENV.PEAK || '8000');
const STEP = __ENV.STEP || '20s';

export const options = {
  discardResponseBodies: true,
  scenarios: {
    ramp: {
      executor: 'ramping-arrival-rate',
      startRate: 500,
      timeUnit: '1s',
      preAllocatedVUs: 500,
      maxVUs: 4000,
      stages: [0.125, 0.25, 0.375, 0.5, 0.625, 0.75, 0.875, 1].flatMap((f) => [
        { target: Math.round(PEAK * f), duration: '5s' },  // ramp to the step
        { target: Math.round(PEAK * f), duration: STEP },  // hold
      ]),
    },
  },
  thresholds: { http_req_failed: ['rate<0.01'] },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

const params = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const res = http.post(`${BASE_URL}/jobs`, '{"type":"noop"}', params);
  if (res.status === 503) shed.add(1);
  check(res, { 'status is 201': (r) => r.status === 201 });
}
