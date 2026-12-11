// Component-owned queue: no shared responses, credentials, retries or server state.
export function createSerialRequestQueue() {
  let active = false;
  const waiting: Array<() => void> = [];
  const pump = () => {
    if (active) return;
    waiting.shift()?.();
  };
  return function run<T>(task: (requestSignal: AbortSignal) => Promise<T>, signal?: AbortSignal): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      let started = false;
      const aborted = () => new DOMException("Request aborted", "AbortError");
      const onAbort = () => {
        if (started) return; // A server query can outlive browser cancellation.
        const index = waiting.indexOf(start);
        if (index >= 0) waiting.splice(index, 1);
        signal?.removeEventListener("abort", onAbort);
        reject(aborted());
      };
      const start = () => {
        started = true;
        active = true;
        signal?.removeEventListener("abort", onAbort);
        // Also catch synchronous errors and an abort before this microtask runs.
        Promise.resolve().then(() => {
          if (signal?.aborted) throw aborted();
          // Do not abort an admitted fetch on effect cleanup: releasing the browser
          // promise early does not release the server admission slot. Obsolete
          // consumers ignore the result; queued obsolete work is still cancelled.
          return task(new AbortController().signal);
        }).then(resolve, reject).finally(() => {
          active = false;
          pump();
        });
      };
      if (signal?.aborted) { reject(aborted()); return; }
      signal?.addEventListener("abort", onAbort, { once: true });
      waiting.push(start);
      pump();
    });
  };
}
