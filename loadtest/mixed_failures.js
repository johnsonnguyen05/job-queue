// Failure handling under load. Job mix:
//   80% noop                                  → must all succeed on attempt 1
//   15% flaky {failTimes: 0..3}, maxAttempts 5 → must all succeed on attempt failTimes+1
//    5% poison, maxAttempts 3                 → must all land in the DLQ with attempts=3
// run.sh checks these per-type outcomes in SQL (loadtest/verify_mixed.sql).
//
//   RATE=1000 DURATION=60s ./loadtest/run.sh mixed
import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = parseInt(__ENV.RATE || '1000');
const DURATION = __ENV.DURATION || '60s';

export const options = {
  discardResponseBodies: true,
  scenarios: {
    mixed: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 200,
      maxVUs: 2000,
    },
  },
  thresholds: { http_req_failed: ['rate<0.001'], http_req_duration: ['p(99)<250'] },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

const params = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const r = Math.random();
  let body;
  if (r < 0.80) body = { type: 'noop' };
  else if (r < 0.95) body = { type: 'flaky', payload: { failTimes: Math.floor(Math.random() * 4) }, maxAttempts: 5 };
  else body = { type: 'poison', maxAttempts: 3 };
  const res = http.post(`${BASE_URL}/jobs`, JSON.stringify(body), params);
  check(res, { 'status is 201': (x) => x.status === 201 });
}
