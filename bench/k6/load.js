// k6 load script shared by system A and B. Parameters come from env vars (see README).
import http from 'k6/http';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL;
const MODE = __ENV.MODE || 'rate';            // rate | vus | spike
const RATE = parseInt(__ENV.RATE || '1000');
const VUS = parseInt(__ENV.VUS || '128');
const DURATION = __ENV.DURATION || '30s';
const RAMP = __ENV.RAMP || '3s';
const SHOWS = parseInt(__ENV.SHOWS || '100');
const HOT_RATIO = parseFloat(__ENV.HOT_RATIO || '0');
const HOT_SHOW = parseInt(__ENV.HOT_SHOW || '1');
const MAX_VUS = parseInt(__ENV.MAX_VUS || '3000');

const reservedQty = new Counter('reserved_qty');
const resOk = new Counter('res_ok');
const resSoldOut = new Counter('res_sold_out');
const resFailed = new Counter('res_failed');

function scenario() {
  if (MODE === 'vus') return { executor: 'constant-vus', vus: VUS, duration: DURATION };
  if (MODE === 'spike') return {
    executor: 'ramping-arrival-rate', startRate: 0, timeUnit: '1s',
    preAllocatedVUs: 500, maxVUs: MAX_VUS,
    stages: [{ target: RATE, duration: RAMP }, { target: RATE, duration: DURATION }],
  };
  return { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: DURATION,
           preAllocatedVUs: 300, maxVUs: MAX_VUS };
}

export const options = {
  scenarios: { load: scenario() },
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  systemTags: ['status', 'error_code'],
};

http.setResponseCallback(http.expectedStatuses(201, 409));
const params = { headers: { 'Content-Type': 'application/json' }, timeout: '5s' };

export default function () {
  const showId = (HOT_RATIO > 0 && Math.random() < HOT_RATIO) ? HOT_SHOW : 1 + Math.floor(Math.random() * SHOWS);
  const qty = 1 + Math.floor(Math.random() * 4);
  const userId = Math.floor(Math.random() * 1e9);
  const res = http.post(BASE + '/reservations', JSON.stringify({ showId, userId, qty }), params);
  if (res.status === 201) { resOk.add(1); reservedQty.add(qty); }
  else if (res.status === 409) resSoldOut.add(1);
  else resFailed.add(1);
}

export function handleSummary(data) {
  return { [__ENV.SUMMARY || 'summary.json']: JSON.stringify(data) };
}
