import http from 'k6/http';
import exec from 'k6/execution';
import { SharedArray } from 'k6/data';
import { Rate, Trend } from 'k6/metrics';

const items = new SharedArray('items', () => JSON.parse(open('./items.json')));
const baseURL = __ENV.BASE_URL || 'http://127.0.0.1:8000';
const rate = Number(__ENV.RATE || 60);
const sequential = __ENV.SEQUENTIAL === '1';
const ok = new Rate('success');
const available = new Rate('available');
const fast = new Rate('faster_than_350ms');
const successDuration = new Trend('success_duration', true);

export const options = {
  scenarios: {
    predictions: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Math.max(20, Math.ceil(rate * 0.45)),
      maxVUs: Math.max(50, rate * 2),
    },
  },
  thresholds: {
    success: ['rate>=0.995'],
    available: ['rate>=0.995'],
    faster_than_350ms: ['rate>=0.99'],
    dropped_iterations: ['count==0'],
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const index = sequential ? exec.scenario.iterationInTest : Math.floor(Math.random() * items.length);
  const id = items[index % items.length];
  const response = http.post(`${baseURL}/simple_predict?item_id=${id}`, null, {
    tags: { name: 'POST /simple_predict' },
    timeout: '10s',
  });
  const duration = response.timings.duration;
  ok.add(response.status === 200);
  available.add(response.status > 0 && response.status < 500);
  fast.add(response.status > 0 && duration <= 350);
  if (response.status === 200) {
    successDuration.add(duration);
  }
}
