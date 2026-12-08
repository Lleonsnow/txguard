import http from "k6/http";
import { check, sleep } from "k6";
import { SharedArray } from "k6/data";

const BASE_URL = __ENV.BASE_URL || "http://localhost:8000";
const ACCOUNTS = Number(__ENV.ACCOUNTS || 100000);

const accounts = new SharedArray("accounts", function () {
  const out = [];
  for (let i = 0; i < Math.min(ACCOUNTS, 10000); i++) {
    out.push(`lg-${String(i).padStart(6, "0")}`);
  }
  return out;
});

export const options = {
  scenarios: {
    http_ingest: {
      executor: "ramping-arrival-rate",
      startRate: 50,
      timeUnit: "1s",
      preAllocatedVUs: 50,
      maxVUs: 500,
      stages: [
        { duration: "20s", target: 200 },
        { duration: "30s", target: 1000 },
        { duration: "30s", target: 2000 },
        { duration: "20s", target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.05"],
    http_req_duration: ["p(99)<2000"],
  },
};

function body() {
  const account = accounts[Math.floor(Math.random() * accounts.length)];
  return JSON.stringify({
    account_id: account,
    merchant_id: "m-k6",
    mcc: "5411",
    amount: (Math.random() * 90 + 5).toFixed(2),
    currency: "USD",
    country: "US",
    device_id: `dev-${account}`,
    ip: "10.0.0.2",
    channel: "ecom",
  });
}

export default function () {
  const res = http.post(`${BASE_URL}/transactions`, body(), {
    headers: { "content-type": "application/json" },
  });
  check(res, { "status 200": (r) => r.status === 200 });
}
