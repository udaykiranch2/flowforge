import http from "k6/http";
import { check, sleep } from "k6";
import { Rate, Trend } from "k6/metrics";

const completed = new Rate("workflow_completed");
const latency = new Trend("workflow_end_to_end_ms", true);
const base = __ENV.FLOWFORGE_BASE_URL || "http://localhost:8080";
const tenantKey = __ENV.FLOWFORGE_API_KEY;
const definition = JSON.parse(open("../docs/order-workflow.json"));

export const options = {
    vus: Number(__ENV.FLOWFORGE_VUS || 5),
    iterations: Number(__ENV.FLOWFORGE_ITERATIONS || 25),
    thresholds: { http_req_failed: ["rate<0.01"], workflow_completed: ["rate==1"] },
    summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"]
};

export function setup() {
    if (!tenantKey) throw new Error("Set FLOWFORGE_API_KEY");
    const headers = { "X-API-Key": tenantKey, "Content-Type": "application/json" };
    const response = http.post(base + "/workflows", JSON.stringify(definition), { headers });
    if (response.status !== 201) throw new Error("Registration returned HTTP " + response.status);
    return { workflowId: response.json("id"), version: response.json("version"), nonce: Date.now() };
}

export default function ({ workflowId, version, nonce }) {
    const headers = { "X-API-Key": tenantKey, "Content-Type": "application/json" };
    const started = Date.now();
    const submitted = http.post(base + "/workflows/" + workflowId + "/runs",
        JSON.stringify({ version, input: {} }),
        { headers: { ...headers, "Idempotency-Key": "k6-" + nonce + "-" + __VU + "-" + __ITER } });
    if (!check(submitted, { "run is accepted": response => response.status === 202 })) {
        completed.add(false);
        return;
    }

    const id = submitted.json("id");
    let succeeded = false;
    while (Date.now() - started < 60_000) {
        const run = http.get(base + "/runs/" + id, { headers });
        if (run.status !== 200) break;
        const state = run.json("status");
        if (state === "SUCCEEDED") {
            succeeded = true;
            latency.add(Date.now() - started);
            break;
        }
        if (state === "FAILED" || state === "CANCELLED") break;
        sleep(0.25);
    }
    completed.add(succeeded);
}
