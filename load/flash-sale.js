// k6 load test (M6): a flash sale on the live link.
// 80% of requests read the store's product list; 20% are buyers who reserve and, if they
// get a hold, check out. 409 (sold out) and 429 (shed load) are expected answers and are
// counted separately; anything else (5xx, timeouts) counts as an error.
//
// Seed first with seed.sh, then run from this folder, for example:
//   k6 run -e STORE=load-1 -e PRODUCTS=4 -e STOCK=1000 -e RATE=3000 flash-sale.js
// The judges' smaller run: RATE=200 RAMP=10s HOLD=20s PRODUCTS=1 STOCK=100 (see README.md).

import http from 'k6/http';
import exec from 'k6/execution';
import { SharedArray } from 'k6/data';
import { Counter } from 'k6/metrics';

const BASE = (__ENV.BASE_URL || 'https://34-126-211-8.sslip.io').replace(/\/$/, '');
const STORE = __ENV.STORE;
const PRODUCTS = Number(__ENV.PRODUCTS || 4);
const STOCK = Number(__ENV.STOCK || 1000); // per product, as seeded
const RATE = Number(__ENV.RATE || 3000); // target requests a second, reads and buys together
const RAMP = __ENV.RAMP || '30s';
const HOLD = __ENV.HOLD || '60s';

// Every product's users, loaded once and shared by all virtual users.
const users = new SharedArray('users', () => {
  const all = [];
  for (let p = 0; p < PRODUCTS; p++) {
    all.push(...JSON.parse(open(`./users-${STORE}-p${p}.json`)).users);
  }
  return all;
});

const reserved = new Counter('reserve_201');
const soldOut = new Counter('reserve_409');
const shed = new Counter('reserve_429');
const reserveOther = new Counter('reserve_other');
const checkedOut = new Counter('checkout_ok');
const checkoutOther = new Counter('checkout_other');

// 409 and 429 are answers we expect under a flash sale, so they don't count as failed requests.
http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 409, 429));

function rampTo(rate) {
  return {
    executor: 'ramping-arrival-rate',
    startRate: 0,
    timeUnit: '1s',
    preAllocatedVUs: 200,
    maxVUs: 3000,
    stages: [{ target: rate, duration: RAMP }, { target: rate, duration: HOLD }],
  };
}

export const options = {
  scenarios: {
    browse: { ...rampTo(Math.round(RATE * 0.8)), exec: 'browse' },
    buy: { ...rampTo(Math.round(RATE * 0.2)), exec: 'buy' },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'], // 5xx and network errors under 1%
    'http_req_duration{name:products}': ['p(95)<300'],
    'http_req_duration{name:reserve}': ['p(95)<300'],
    'http_req_duration{name:checkout}': ['p(95)<300'],
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export function browse() {
  http.get(`${BASE}/api/stores/${STORE}/products`, { tags: { name: 'products' } });
}

export function buy() {
  const n = exec.scenario.iterationInTest; // a different user for each buyer
  const user = users[n % users.length];
  const auth = { authorization: `Bearer ${user.token}`, 'content-type': 'application/json' };

  const r = http.post(`${BASE}/api/cart/reserve`,
    JSON.stringify({ store_id: STORE, product_id: `p${n % PRODUCTS}`, qty: 1 }),
    { headers: auth, tags: { name: 'reserve' } });
  if (r.status === 409) return soldOut.add(1);
  if (r.status === 429) return shed.add(1);
  if (r.status !== 201) return reserveOther.add(1);
  reserved.add(1);

  const c = http.post(`${BASE}/api/checkout`,
    JSON.stringify({ reservation_id: r.json('reservation_id') }),
    { headers: { ...auth, 'idempotency-key': `load-${STORE}-${n}` }, tags: { name: 'checkout' } });
  if (c.status === 200 || c.status === 201) checkedOut.add(1);
  else checkoutOther.add(1);
}

// A short report of the numbers DESIGN.md asks for, plus the full k6 data as JSON in results/.
export function handleSummary(data) {
  const m = data.metrics;
  const count = (name) => (m[name] ? m[name].values.count : 0);
  const p95 = (name) => {
    const t = m[`http_req_duration{name:${name}}`];
    return t ? `${t.values['p(95)'].toFixed(1)} ms` : 'n/a';
  };
  const seconds = data.state.testRunDurationMs / 1000;
  const requests = count('http_reqs');
  const units = PRODUCTS * STOCK;
  const report = [
    `store ${STORE}, ${PRODUCTS} products x ${STOCK} units, target ${RATE} req/s`,
    `requests: ${requests} in ${seconds.toFixed(1)} s = ${(requests / seconds).toFixed(0)} req/s overall`,
    `p95: products ${p95('products')}, reserve ${p95('reserve')}, checkout ${p95('checkout')}, all ${m.http_req_duration.values['p(95)'].toFixed(1)} ms`,
    `errors (5xx, timeouts, other): ${(m.http_req_failed.values.rate * 100).toFixed(3)}% of requests`,
    `reserve: 201=${count('reserve_201')} 409=${count('reserve_409')} 429=${count('reserve_429')} other=${count('reserve_other')}`,
    `checkout: ok=${count('checkout_ok')} other=${count('checkout_other')}`,
    `oversell seen by k6: ${Math.max(0, count('reserve_201') - units)} (holds ${count('reserve_201')} of ${units} units)`,
    '',
  ].join('\n');
  return {
    stdout: report,
    [`results/${__ENV.NAME || STORE}.json`]: JSON.stringify(data, null, 1),
  };
}
