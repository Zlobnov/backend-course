import { SharedArray } from 'k6/data';
import http from 'k6/http';
import { Rate, Trend } from 'k6/metrics';

const items = new SharedArray('items', () => JSON.parse(open('./items.json')));
const baseURL = __ENV.BASE_URL || 'http://localhost:8000';
const rate = Number(__ENV.RATE || 100);
const vus = Number(__ENV.VUS || Math.max(20, Math.ceil(rate * 0.4)));
const serverErrors = new Rate('server_errors');
const withinSLO = new Rate('within_slo');
const successfulDuration = new Trend('successful_duration', true);

http.setResponseCallback(http.expectedStatuses(200));

export const options = {
  scenarios: {
    predictions: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: vus,
      maxVUs: Math.max(vus, rate),
    },
  },
  systemTags: ['method', 'name', 'status', 'scenario', 'expected_response'],
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    server_errors: ['rate<=0.005'],
    within_slo: ['rate>=0.99'],
  },
};

export default function () {
  const id = items[Math.floor(Math.random() * items.length)];
  const response = http.post(`${baseURL}/simple_predict?item_id=${id}`, null, {
    tags: { name: '/simple_predict' },
  });
  // Сетевые ошибки видны в http_req_failed. Для SLI нужны только полученные ответы.
  if (response.status > 0) {
    serverErrors.add(response.status >= 500 && response.status < 600);
    withinSLO.add(response.timings.duration <= 350);
  }
  if (response.status === 200) {
    successfulDuration.add(response.timings.duration);
  }
}
