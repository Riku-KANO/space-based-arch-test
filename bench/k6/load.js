// k6 load script for both systems. Parameters come from env vars; bench/sbabench/plans.py has the ones that were used.
//
// Each logical reservation has a requestId (UUID). On a timeout, connection error or 503 the same
// requestId is sent again (up to RETRIES times), so the server can tell a retry from a new order.
//
// MODE=steps is an open model: STEPS="500,1000,2000" runs one constant-arrival-rate scenario per rate,
// STEP_DUR each, back to back. Latency of every logical request (all attempts included) goes into a
// fixed log-scale histogram per step (lat_s<step>_b<bucket> counters), so the runner can add the
// histograms of all k6 instances and read true pooled percentiles. The first WARM_S of each step are
// left out of the histogram.
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL;
const MODE = __ENV.MODE || 'rate';            // rate | vus | spike | steps
const RATE = parseInt(__ENV.RATE || '1000');
const VUS = parseInt(__ENV.VUS || '128');
const DURATION = __ENV.DURATION || '30s';
const RAMP = __ENV.RAMP || '3s';
const SHOWS = parseInt(__ENV.SHOWS || '100');
const HOT_RATIO = parseFloat(__ENV.HOT_RATIO || '0');
const HOT_SHOW = parseInt(__ENV.HOT_SHOW || '1');
const MAX_VUS = parseInt(__ENV.MAX_VUS || '3000');
const RETRIES = parseInt(__ENV.RETRIES || '2');
const TIMEOUT = __ENV.TIMEOUT || '5s';
const STEPS = (__ENV.STEPS || '').split(',').filter((x) => x).map((x) => parseInt(x));
const STEP_DUR = __ENV.STEP_DUR || '60s';
const WARM_S = parseFloat(__ENV.WARM_S || '10');

// Histogram: bucket i holds latencies in [B0*F^(i-1), B0*F^i) ms; bucket 0 is < B0, last bucket is >= the top.
const B0 = 0.5, F = 1.2, NB = 56;              // 0.5 ms .. ~13 s
function bucket(ms) {
  if (ms < B0) return 0;
  const i = 1 + Math.floor(Math.log(ms / B0) / Math.log(F));
  return i >= NB ? NB - 1 : i;
}

const reservedQty = new Counter('reserved_qty');
const resOk = new Counter('res_ok');               // 201, first time
const resReplay = new Counter('res_replay');       // 201 answered from the dedup list (an earlier attempt had succeeded)
const resSoldOut = new Counter('res_sold_out');
const resFailed = new Counter('res_failed');       // gave up: outcome unknown to the client
const resRetried = new Counter('res_retried');     // extra attempts sent
const resIndeterminate = new Counter('res_indeterminate');
const resNoQuorum = new Counter('res_no_quorum');

const nSteps = MODE === 'steps' ? STEPS.length : 1;
const hist = [];
for (let s = 0; s < nSteps; s++) {
  const row = [];
  for (let b = 0; b < NB; b++) row.push(new Counter(`lat_s${s}_b${b}`));
  hist.push(row);
}

function durS(d) { const m = /^(\d+(?:\.\d+)?)(ms|s|m)$/.exec(d); if (!m) return 60; const v = parseFloat(m[1]); return m[2] === 'ms' ? v / 1000 : m[2] === 'm' ? v * 60 : v; }

function scenarios() {
  if (MODE === 'vus') return { load: { executor: 'constant-vus', vus: VUS, duration: DURATION, env: { STEP: '0' } } };
  if (MODE === 'spike') return { load: {
    executor: 'ramping-arrival-rate', startRate: 0, timeUnit: '1s', preAllocatedVUs: 500, maxVUs: MAX_VUS,
    stages: [{ target: RATE, duration: RAMP }, { target: RATE, duration: DURATION }], env: { STEP: '0' } } };
  if (MODE === 'steps') {
    const sc = {}; const d = durS(STEP_DUR);
    STEPS.forEach((r, i) => {
      sc[`s${i}`] = { executor: 'constant-arrival-rate', rate: r, timeUnit: '1s', duration: STEP_DUR, startTime: `${i * d}s`,
                      preAllocatedVUs: Math.min(MAX_VUS, Math.max(50, Math.ceil(r * 0.05))), maxVUs: MAX_VUS,
                      gracefulStop: '10s', env: { STEP: String(i) } };
    });
    return sc;
  }
  return { load: { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: DURATION,
                   preAllocatedVUs: 300, maxVUs: MAX_VUS, env: { STEP: '0' } } };
}

const sc = scenarios();
const thresholds = {};
// thresholds that always pass: they make k6 put per-scenario submetrics into the summary
for (const name of Object.keys(sc)) thresholds[`dropped_iterations{scenario:${name}}`] = ['count>=0'];

export const options = {
  scenarios: sc,
  thresholds,
  discardResponseBodies: false,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  systemTags: ['status', 'error_code', 'scenario'],
};

const FINAL = [201, 400, 404, 409, 422];   // sending the same order again would not change these answers
http.setResponseCallback(http.expectedStatuses(201, 409));
const params = { headers: { 'Content-Type': 'application/json' }, timeout: TIMEOUT, responseType: 'text' };

function uuid() {
  if (typeof crypto !== 'undefined' && crypto.randomUUID) return crypto.randomUUID();
  const h = '0123456789abcdef'; let s = '';
  for (let i = 0; i < 36; i++) {
    if (i === 8 || i === 13 || i === 18 || i === 23) s += '-';
    else if (i === 14) s += '4';
    else if (i === 19) s += h[8 + Math.floor(Math.random() * 4)];
    else s += h[Math.floor(Math.random() * 16)];
  }
  return s;
}

export default function () {
  const step = parseInt(__ENV.STEP || '0');
  const showId = (HOT_RATIO > 0 && Math.random() < HOT_RATIO) ? HOT_SHOW : 1 + Math.floor(Math.random() * SHOWS);
  const qty = 1 + Math.floor(Math.random() * 4);
  const userId = Math.floor(Math.random() * 1e9);
  const body = JSON.stringify({ requestId: uuid(), showId, userId, qty });
  const t0 = Date.now();
  let res = null;
  for (let attempt = 0; attempt <= RETRIES; attempt++) {
    if (attempt > 0) resRetried.add(1);
    res = http.post(BASE + '/reservations', body, params);
    if (FINAL.includes(res.status)) break;
    if (res.status === 503 && res.body) {
      if (res.body.indexOf('indeterminate') >= 0) resIndeterminate.add(1);
      else if (res.body.indexOf('no_quorum') >= 0) resNoQuorum.add(1);
    }
  }
  const ms = Date.now() - t0;
  if (res.status === 201) {
    if (res.body && res.body.indexOf('"replay":true') >= 0) resReplay.add(1); else resOk.add(1);
    reservedQty.add(qty);
  } else if (res.status === 409) resSoldOut.add(1);
  else resFailed.add(1);
  const inStep = (Date.now() - exec.scenario.startTime) / 1000;
  if (inStep >= WARM_S && step < hist.length) hist[step][bucket(ms)].add(1);
}

export function handleSummary(data) {
  data.sba_hist = { mode: MODE, b0: B0, f: F, nb: NB, steps: MODE === 'steps' ? STEPS : [RATE], step_dur: MODE === 'steps' ? STEP_DUR : DURATION, warm_s: WARM_S };
  return { [__ENV.SUMMARY || 'summary.json']: JSON.stringify(data) };
}
