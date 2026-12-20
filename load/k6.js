import http from 'k6/http';
import { Rate } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const ids = new SharedArray('items', () => JSON.parse(open('./items.json')));
const errors = new Rate('server_errors');
const fast = new Rate('within_latency');
const rate = Number(__ENV.RATE || 20);

export const options = {
  scenarios: {
    predictions: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '1m',
      preAllocatedVUs: Math.ceil(rate * 0.4) + 10,
      maxVUs: Math.max(1000, Math.ceil(rate * 0.5) + 50),
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)'],
  thresholds: {
    server_errors: ['rate<=0.005'],
    within_latency: ['rate>=0.95'],
    dropped_iterations: ['count==0'],
    http_req_failed: ['rate<=0.005'],
  },
};

export default function () {
  const id = ids[Math.floor(Math.random() * ids.length)];
  const res = http.post(`${__ENV.BASE_URL}/simple_predict?item_id=${id}`, null,
    {tags: {name: 'simple_predict'}});
  errors.add(res.status >= 500 || !res.status);
  fast.add(res.timings.duration <= 350);
}
