"use strict";

const form = document.getElementById("controls");
const key = document.getElementById("key");
const runId = document.getElementById("run-id");
const notice = document.getElementById("notice");
const details = document.getElementById("details");
const metadata = document.getElementById("metadata");
const runStatus = document.getElementById("run-status");
const tasks = document.getElementById("tasks");
const demo = document.getElementById("demo");
const load = document.getElementById("load");
const cancel = document.getElementById("cancel");

const terminal = new Set(["SUCCEEDED", "FAILED", "CANCELLED"]);
const uuid = /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i;
let generation = 0;
let timer;

function showNotice(message, error = false) {
    notice.textContent = message;
    notice.classList.toggle("error", error);
}

function reset() {
    clearTimeout(timer);
    details.hidden = true;
    showNotice("");
    return ++generation;
}

async function api(path, body, idempotencyKey) {
    const headers = { "X-API-Key": key.value.trim() };
    const options = { headers, cache: "no-store" };
    if (body !== undefined) {
        options.method = "POST";
        headers["Content-Type"] = "application/json";
        if (idempotencyKey) headers["Idempotency-Key"] = idempotencyKey;
        options.body = JSON.stringify(body);
    }
    const response = await fetch(path, options);
    if (!response.ok) {
        const problem = await response.json().catch(() => ({}));
        throw new Error(problem.detail || problem.title || "Request failed with HTTP " + response.status);
    }
    return response.json();
}

function setStatus(element, state) {
    element.dataset.state = state;
    element.textContent = state.replaceAll("_", " ");
}

function render(run, taskList) {
    metadata.textContent = run.id + " · Definition v" + run.definitionVersion;
    setStatus(runStatus, run.status);
    cancel.disabled = terminal.has(run.status);
    const rows = taskList.map(task => {
        const row = document.createElement("tr");
        row.insertCell().textContent = task.id;
        const state = document.createElement("span");
        state.className = "status";
        setStatus(state, task.status);
        row.insertCell().append(state);
        row.insertCell().textContent = task.attempt + " / " + task.maxAttempts;
        row.insertCell().textContent = task.error || "—";
        return row;
    });
    tasks.replaceChildren(...rows);
    details.hidden = false;
}

async function refresh(id, token) {
    try {
        const [run, taskList] = await Promise.all([api("/runs/" + id), api("/runs/" + id + "/tasks")]);
        if (token !== generation) return;
        render(run, taskList);
        showNotice("");
        if (!terminal.has(run.status)) timer = setTimeout(() => refresh(id, token), 900);
    } catch (error) {
        if (token === generation) showNotice(error.message, true);
    }
}

form.addEventListener("submit", event => {
    event.preventDefault();
    const token = reset();
    const id = runId.value.trim();
    if (!uuid.test(id)) {
        showNotice("Enter a valid run ID.", true);
        runId.focus();
        return;
    }
    refresh(id, token);
});

for (const field of [key, runId]) field.addEventListener("input", reset);

demo.addEventListener("click", async () => {
    if (!key.reportValidity()) return;
    const token = reset();
    demo.disabled = true;
    load.disabled = true;
    showNotice("Submitting order demo…");
    try {
        const workflow = await api("/workflows", {
            name: "order-processing",
            tasks: [
                { id: "validate-order", dependsOn: [] },
                { id: "process-payment", dependsOn: ["validate-order"] },
                { id: "reserve-inventory", dependsOn: ["validate-order"] },
                { id: "ship-order", dependsOn: ["process-payment", "reserve-inventory"] }
            ]
        });
        if (token !== generation) return;
        const run = await api("/workflows/" + workflow.id + "/runs", {
            version: workflow.version,
            input: { taskOptions: {
                "process-payment": { delayMs: 700 },
                "reserve-inventory": { delayMs: 900 }
            } }
        }, crypto.randomUUID());
        if (token !== generation) return;
        runId.value = run.id;
        await refresh(run.id, token);
    } catch (error) {
        if (token === generation) showNotice(error.message, true);
    } finally {
        demo.disabled = false;
        load.disabled = false;
    }
});

cancel.addEventListener("click", async () => {
    const id = runId.value.trim();
    const token = ++generation;
    clearTimeout(timer);
    cancel.disabled = true;
    try {
        await api("/runs/" + id + "/cancel", {});
        await refresh(id, token);
    } catch (error) {
        if (token === generation) {
            showNotice(error.message, true);
            cancel.disabled = false;
        }
    }
});
