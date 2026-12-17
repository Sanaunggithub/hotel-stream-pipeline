import http from 'k6/http';
import { check } from 'k6';

const rate = Number(__ENV.RATE || 200);
const baseUrl = (__ENV.BASE_URL || 'http://api:8080').replace(/\/+$/, '');
const destinations = [
  'Bangkok',
  'Tokyo',
  'Singapore',
  'Bali',
  'Seoul',
  'Phuket',
  'Chiang Mai',
  'Hong Kong',
  'Osaka',
  'Kuala Lumpur',
];

export const options = {
  scenarios: {
    steady: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '2m',
      preAllocatedVUs: 50,
      maxVUs: 200,
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)'],
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<50', 'p(99)<150'],
    'http_req_duration{name:stats}': ['p(95)<50'],
    'http_req_duration{name:summary}': ['p(95)<50'],
    checks: ['rate==1'],
  },
};

export default function () {
  const destination = destinations[Math.floor(Math.random() * destinations.length)];
  const stats = Math.random() < 0.7;
  const name = stats ? 'stats' : 'summary';
  const minutes = stats ? 10 : 60;
  const response = http.get(
    `${baseUrl}/destinations/${encodeURIComponent(destination)}/${name}?minutes=${minutes}`,
    { tags: { name } },
  );
  check(response, { 'status is 200': (res) => res.status === 200 });
}

export function handleSummary(data) {
  const rate = __ENV.RATE || "200";
  return { [`/scripts/results/api-${rate}rps.json`]: JSON.stringify(data, null, 2) };
}
