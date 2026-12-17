// Idempotency under concurrency: many VUs send requests whose Idempotency-Keys come from a
// small pool, so the same key is often in flight from several VUs at once.
// Expect exactly KEYS rows in the jobs table and exactly KEYS responses with 201;
// everything else must be 200 with Idempotent-Replayed: true.
//
//   KEYS=2000 ./loadtest/run.sh idempotency
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const KEYS = parseInt(__ENV.KEYS || '2000');

const created = new Counter('idem_created_201');
const replayed = new Counter('idem_replayed_200');
const unexpected = new Counter('idem_unexpected');

export const options = {
  discardResponseBodies: true,
  scenarios: {
    dupes: { executor: 'shared-iterations', vus: 200, iterations: KEYS * 10, maxDuration: '5m' },
  },
  thresholds: {
    idem_created_201: [`count==${KEYS}`],
    idem_unexpected: ['count==0'],
    http_req_failed: ['rate==0'],
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

// setup() runs once, so every VU shares the same key prefix. (Init code runs once per VU.)
export function setup() {
  return { runId: __ENV.RUN_ID || `${Date.now()}` };
}

export default function (data) {
  const key = `${data.runId}-${Math.floor(Math.random() * KEYS)}`;
  const res = http.post(`${BASE_URL}/jobs`, '{"type":"noop"}', {
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key },
    responseCallback: http.expectedStatuses(200, 201),
  });
  if (res.status === 201) created.add(1);
  else if (res.status === 200 && res.headers['Idempotent-Replayed'] === 'true') replayed.add(1);
  else unexpected.add(1);
  check(res, { '200 or 201': (r) => r.status === 200 || r.status === 201 });
}
