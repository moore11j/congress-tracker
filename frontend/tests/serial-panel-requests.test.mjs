import assert from "node:assert/strict";
import test from "node:test";
import { createSerialRequestQueue } from "../lib/serialRequestQueue.ts";

const tick = () => new Promise(resolve => setImmediate(resolve));
const deferred = () => {
  let resolve;
  const promise = new Promise(done => { resolve = done; });
  return { promise, resolve };
};

test("five insider panels run once in order with only one active request", async () => {
  const run = createSerialRequestQueue();
  const gates = Array.from({length: 5}, deferred);
  const started = []; let active = 0; let peak = 0;
  const requests = gates.map((gate, index) => run(async () => {
    started.push(index); peak = Math.max(peak, ++active);
    await gate.promise; active--; return index;
  }));
  for (let i = 0; i < gates.length; i++) {
    await tick(); assert.deepEqual(started, Array.from({length: i + 1}, (_, n) => n));
    gates[i].resolve();
  }
  assert.deepEqual(await Promise.all(requests), [0, 1, 2, 3, 4]);
  assert.equal(peak, 1);
});

test("navigation abort removes waiting work without sending it or blocking the next panel", async () => {
  const run = createSerialRequestQueue(); const gate = deferred();
  const first = run(() => gate.promise);
  const controller = new AbortController(); let called = false;
  const skipped = run(async () => { called = true; }, controller.signal);
  const rejected = assert.rejects(skipped, {name: "AbortError"});
  const next = run(async () => "next");
  controller.abort(); await rejected; gate.resolve(); await first;
  assert.equal(await next, "next"); assert.equal(called, false);
});

test("aborting active work does not admit another fetch before the active fetch settles", async () => {
  const run = createSerialRequestQueue(); const gate = deferred();
  const controller = new AbortController(); let secondStarted = false;
  const first = run(() => gate.promise, controller.signal);
  await tick(); controller.abort();
  const second = run(async () => { secondStarted = true; });
  await tick(); assert.equal(secondStarted, false);
  gate.resolve(); await first; await second; assert.equal(secondStarted, true);
});

test("synchronous and async failures release the lane without retries", async () => {
  const run = createSerialRequestQueue(); let calls = 0;
  await assert.rejects(run(() => { calls++; throw Error("sync"); }), /sync/);
  await assert.rejects(run(async () => { calls++; throw Error("async"); }), /async/);
  assert.equal(await run(async () => ++calls), 3);
});

test("already aborted and pre-dispatch aborted requests never execute", async () => {
  const run = createSerialRequestQueue(); let calls = 0;
  const a = new AbortController(); a.abort();
  await assert.rejects(run(async () => ++calls, a.signal), {name: "AbortError"});
  const b = new AbortController(); const pending = run(async () => ++calls, b.signal);
  b.abort(); await assert.rejects(pending, {name: "AbortError"});
  assert.equal(calls, 0); assert.equal(await run(async () => "ok"), "ok");
});

test("component instances do not share responses, queued work or account state", async () => {
  const first = createSerialRequestQueue(); const second = createSerialRequestQueue();
  const gate = deferred(); const pending = first(() => gate.promise);
  assert.equal(await second(async () => "separate"), "separate");
  gate.resolve("first"); assert.equal(await pending, "first");
});

test("effect cancellation cannot release the lane while the admitted server request is running", async () => {
  const run = createSerialRequestQueue(); const server = deferred();
  const consumer = new AbortController(); let requestSignal; let nextStarted = false;
  const first = run(signal => {
    requestSignal = signal;
    return new Promise((resolve, reject) => {
      signal.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")));
      server.promise.then(resolve);
    });
  }, consumer.signal);
  await tick(); consumer.abort();
  const next = run(async () => { nextStarted = true; return "current"; });
  await tick(); assert.equal(requestSignal.aborted, false); assert.equal(nextStarted, false);
  server.resolve("obsolete"); await first; assert.equal(await next, "current");
});
