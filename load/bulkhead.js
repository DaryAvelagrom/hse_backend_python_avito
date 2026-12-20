import http from 'k6/http';
import exec from 'k6/execution';
import { Rate, Trend } from 'k6/metrics';
import { sleep } from 'k6';

const rate = Number(__ENV.RATE || 1200);
const duration = __ENV.DURATION || '15s';
const success = new Trend('success_ms', true);
const errors = new Rate('overload_errors');
const rejected = new Rate('shed');
const recovery = new Trend('recovery_ms', true);
const payload = JSON.stringify({
  item_id: 1, seller_id: 1, is_verified_seller: false, images_qty: 0,
  category: 1, name: 'Test', description: 'Load test',
});

export const options = {
  scenarios: {
    stress: {
      executor: 'constant-arrival-rate', rate, duration, timeUnit: '1s',
      preAllocatedVUs: Number(__ENV.VUS || Math.ceil(rate * 0.5)), maxVUs: Math.max(rate * 2, Number(__ENV.VUS || 0)),
    },
    probe: {
      executor: 'per-vu-iterations', vus: 1, iterations: 1,
      startTime: duration, exec: 'probe', maxDuration: '30s',
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: { dropped_iterations: ['count==0'], recovery_ms: ['max<30000'] },
};

function predict() {
  return http.post(`${__ENV.BASE_URL}/predict`, payload,
    { headers: { 'Content-Type': 'application/json' } });
}

export default function () {
  const res = predict();
  if (res.status === 200) success.add(res.timings.duration);
  errors.add(res.status !== 200);
  rejected.add(res.status === 503 && !!res.headers['Retry-After']);
}

export function probe() {
  let streak = 0;
  while (streak < 5) {
    const res = predict();
    streak = res.status === 200 && res.timings.duration <= 350 ? streak + 1 : 0;
    if (streak < 5) sleep(0.1);
  }
  recovery.add(Date.now() - exec.scenario.startTime);
}
