import { ApiError, apiFetch } from './api';

/**
 * Live task updates (experimental, see docs/explanation/live-task-events.md).
 * GET /v1.0/m8flow/task-events only says that the user's task list may have
 * changed; the list itself always comes from the normal API. While the stream
 * is closed, refused or switched off, lists poll as before.
 */
export const TASK_EVENTS_PATH = '/v1.0/m8flow/task-events';

export const POLL_INTERVAL_MS = 30_000;
/** Safety refresh while the stream is open, because events can be lost. */
export const LIVE_REFRESH_INTERVAL_MS = 5 * 60_000;
/** A busy task list is fetched at most once per this interval. */
const MIN_REFRESH_GAP_MS = 1_000;
/** The server writes at least every 20 s, so a longer silence is a dead connection. */
const SILENCE_LIMIT_MS = 45_000;
const FIRST_RETRY_MS = 1_000;
const MAX_RETRY_MS = 60_000;
/** The server lost its listener or the switch is off; retrying at once can't help. */
const UNAVAILABLE_RETRY_MS = 30_000;
/** Everyone in the tenant gets `tasks.invalidated` at once, so they don't all refetch at once. */
const INVALIDATED_SPREAD_MS = 2_000;

/** Called when a list should be refetched, after `delayMs`. */
type Listener = (delayMs: number) => void;

// One stream per tab, shared by every mounted list.
const listeners = new Set<Listener>();
let connection: AbortController | null = null;
let live = false;

function notify(delayMs = 0) {
  for (const listener of listeners) listener(delayMs);
}

async function readStream(response: Response, controller: AbortController): Promise<void> {
  if (!response.body) return;
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = '';
  let silence: number | undefined;
  const expectData = () => {
    window.clearTimeout(silence);
    silence = window.setTimeout(() => void reader.cancel().catch(() => {}), SILENCE_LIMIT_MS);
  };
  try {
    for (;;) {
      expectData();
      const { done, value } = await reader.read();
      if (done || controller.signal.aborted) return;
      if (!live) {
        live = true;
        notify(); // whatever happened while no stream was open
      }
      buffer += value;
      const lines = buffer.split('\n');
      buffer = lines.pop() ?? '';
      const events = lines.filter((line) => line.startsWith('event: ')).map((line) => line.slice(7).trim());
      if (events.some((name) => name !== 'tasks.invalidated')) notify();
      else if (events.length > 0) notify(Math.random() * INVALIDATED_SPREAD_MS);
    }
  } finally {
    window.clearTimeout(silence);
  }
}

function wait(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = window.setTimeout(resolve, ms);
    signal.addEventListener('abort', () => {
      window.clearTimeout(timer);
      resolve();
    }, { once: true });
  });
}

async function run(controller: AbortController): Promise<void> {
  const { signal } = controller;
  let retry = FIRST_RETRY_MS;
  while (!signal.aborted) {
    let pause = retry;
    try {
      // apiFetch renews an expired token, which is how the stream survives expiry.
      const response = await apiFetch(TASK_EVENTS_PATH, { headers: { Accept: 'text/event-stream' }, signal });
      await readStream(response, controller);
    } catch (error) {
      const status = error instanceof ApiError ? error.status : undefined;
      // Not enabled on this backend, or not allowed for this user: polling is all there is.
      if (status === 403 || status === 404) return;
      if (status === 503) pause = UNAVAILABLE_RETRY_MS;
    }
    if (signal.aborted) return;
    retry = live ? FIRST_RETRY_MS : Math.min(retry * 2, MAX_RETRY_MS);
    if (live) pause = FIRST_RETRY_MS;
    live = false;
    // Spread out, so a restarted server doesn't get every tab back at once.
    await wait(pause * (0.5 + Math.random()), signal);
  }
}

function connect() {
  if (connection || listeners.size === 0 || document.visibilityState !== 'visible') return;
  connection = new AbortController();
  void run(connection);
}

function disconnect() {
  connection?.abort();
  connection = null;
  live = false;
}

function onVisibilityChange() {
  if (document.visibilityState === 'visible') {
    notify();
    connect();
  } else {
    disconnect(); // browsers allow about six HTTP/1.1 connections per site
  }
}

function subscribe(listener: Listener): () => void {
  if (listeners.size === 0) document.addEventListener('visibilitychange', onVisibilityChange);
  listeners.add(listener);
  connect();
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) {
      document.removeEventListener('visibilitychange', onVisibilityChange);
      disconnect();
    }
  };
}

/**
 * Loads a task list now and keeps it fresh until the returned function is
 * called: on task events, and by polling when there is no stream. `load` gets
 * `true` for every load but the first. Loads never overlap, and a change that
 * arrives during a load causes one more load after it.
 */
export function keepTaskListFresh(load: (background: boolean) => Promise<void>): () => void {
  let stopped = false;
  let loading = false;
  let changedWhileLoading = false;
  let startedAt = 0;
  let pending: number | undefined;

  const start = (background: boolean) => {
    window.clearTimeout(pending);
    pending = undefined;
    loading = true;
    changedWhileLoading = false;
    startedAt = Date.now();
    void load(background).finally(() => {
      loading = false;
      if (changedWhileLoading) changed(0);
    });
  };

  const changed = (delayMs: number) => {
    if (stopped || pending !== undefined) return;
    if (loading) {
      changedWhileLoading = true;
      return;
    }
    const delay = Math.max(delayMs, startedAt + MIN_REFRESH_GAP_MS - Date.now());
    if (delay <= 0) start(true);
    else pending = window.setTimeout(() => {
      pending = undefined;
      if (loading) changedWhileLoading = true;
      else start(true);
    }, delay);
  };

  start(false);
  const unsubscribe = subscribe(changed);
  const timer = window.setInterval(() => {
    if (document.visibilityState !== 'visible' || loading) return;
    if (!live || Date.now() - startedAt >= LIVE_REFRESH_INTERVAL_MS) start(true);
  }, POLL_INTERVAL_MS);

  return () => {
    stopped = true;
    window.clearTimeout(pending);
    window.clearInterval(timer);
    unsubscribe();
  };
}
