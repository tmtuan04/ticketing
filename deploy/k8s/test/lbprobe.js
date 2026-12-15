// Dùng bởi deploy/k8s/test/lbtest.sh. Tải nhẹ trong cluster: GET /events/:id/seats gọi thẳng Service gateway (mỗi request gateway gọi
// inventory.ListSeatAvailability một lần). X-Forwarded-For ngẫu nhiên để không đụng rate limit
// 120/phút/IP (gateway TRUST_PROXY=1 tin 1 hop) — chỉ dùng cho kiểm thử.
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  vus: Number(__ENV.VUS || 10),
  duration: __ENV.DURATION || '40s',
  summaryTrendStats: ['avg', 'p(95)', 'max'],
};

const url = `http://gateway.ticketing:3000/events/${__ENV.EVENT}/seats`;

export default function () {
  const ip = `10.${__VU % 250}.${__ITER % 250}.${Math.floor(Math.random() * 250)}`;
  const res = http.get(url, { headers: { 'X-Forwarded-For': ip }, timeout: '5s' });
  check(res, { 'status 200': (r) => r.status === 200 });
  if (res.status !== 200) console.log(`status=${res.status} body=${String(res.body).slice(0, 120)}`);
}
