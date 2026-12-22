import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

vi.mock('./api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('./api')>()),
  apiFetch: vi.fn(),
}));

import { ApiError, apiFetch } from './api';
import { keepTaskListFresh, LIVE_REFRESH_INTERVAL_MS, POLL_INTERVAL_MS, TASK_EVENTS_PATH } from './taskEvents';

const mockFetch = vi.mocked(apiFetch);
const CREATED = 'event: task.created\ndata: {"task_id":1}\n\n';

/** A stream the test writes to; `opened()` counts connections. */
function serveStreams() {
  const streams: { send: (text: string) => void; end: () => void; aborted: () => boolean }[] = [];
  mockFetch.mockImplementation(async (_path, init) => {
    let controller!: ReadableStreamDefaultController<Uint8Array>;
    const body = new ReadableStream<Uint8Array>({ start: (c) => void (controller = c) });
    init?.signal?.addEventListener('abort', () => {
      try { controller.error(new DOMException('aborted', 'AbortError')); } catch { /* already closed */ }
    });
    streams.push({
      send: (text) => controller.enqueue(new TextEncoder().encode(text)),
      end: () => controller.close(),
      aborted: () => Boolean(init?.signal?.aborted),
    });
    controller.enqueue(new TextEncoder().encode(': connected\n\n'));
    return new Response(body);
  });
  return streams;
}

let visibility: DocumentVisibilityState;
let stop: (() => void) | undefined;
const later = (ms: number) => vi.advanceTimersByTimeAsync(ms);
const setVisibility = (state: DocumentVisibilityState) => {
  visibility = state;
  document.dispatchEvent(new Event('visibilitychange'));
};

beforeEach(() => {
  vi.useFakeTimers();
  vi.spyOn(Math, 'random').mockReturnValue(0.5);
  visibility = 'visible';
  vi.spyOn(document, 'visibilityState', 'get').mockImplementation(() => visibility);
});

afterEach(() => {
  stop?.();
  stop = undefined;
  vi.useRealTimers();
  vi.restoreAllMocks();
  mockFetch.mockReset();
});

describe('keepTaskListFresh', () => {
  it('refreshes on an event, and only every 5 minutes without one', async () => {
    const streams = serveStreams();
    const load = vi.fn().mockResolvedValue(undefined);
    stop = keepTaskListFresh(load);
    await later(2_000);
    expect(load.mock.calls).toEqual([[false], [true]]); // first load, then the catch-up
    expect(mockFetch).toHaveBeenCalledWith(TASK_EVENTS_PATH, expect.anything());

    streams[0].send(CREATED);
    await later(0);
    expect(load).toHaveBeenCalledTimes(3);

    for (let quiet = 0; quiet < LIVE_REFRESH_INTERVAL_MS - POLL_INTERVAL_MS; quiet += 20_000) {
      streams[0].send(': keep-alive\n\n');
      await later(20_000);
    }
    expect(load).toHaveBeenCalledTimes(3);
    for (let quiet = 0; quiet < 2 * POLL_INTERVAL_MS; quiet += 20_000) {
      streams[0].send(': keep-alive\n\n');
      await later(20_000);
    }
    expect(load).toHaveBeenCalledTimes(4);
    expect(streams).toHaveLength(1);
  });

  it('reads an event that arrives in two pieces', async () => {
    const streams = serveStreams();
    const load = vi.fn().mockResolvedValue(undefined);
    stop = keepTaskListFresh(load);
    await later(2_000);
    streams[0].send('event: task.cre');
    await later(1_000);
    expect(load).toHaveBeenCalledTimes(2);
    streams[0].send('ated\ndata: {}\n\n');
    await later(1_000);
    expect(load).toHaveBeenCalledTimes(3);
  });

  it('merges a burst, and loads again when a change arrives during a load', async () => {
    const streams = serveStreams();
    let finish = () => {};
    const load = vi.fn().mockResolvedValue(undefined);
    stop = keepTaskListFresh(load);
    await later(2_000);
    load.mockImplementation(() => new Promise<void>((resolve) => (finish = resolve)));
    streams[0].send(CREATED);
    await later(0);
    expect(load).toHaveBeenCalledTimes(3);
    for (let i = 0; i < 5; i += 1) streams[0].send(CREATED);
    await later(1_500);
    expect(load).toHaveBeenCalledTimes(3); // still running
    finish();
    await later(0);
    expect(load).toHaveBeenCalledTimes(4);
    finish();
    await later(5_000);
    expect(load).toHaveBeenCalledTimes(4);
  });

  it('polls while the stream is refused, and refreshes when it comes back', async () => {
    mockFetch.mockRejectedValue(new ApiError(TASK_EVENTS_PATH, 503));
    const load = vi.fn().mockResolvedValue(undefined);
    stop = keepTaskListFresh(load);
    await later(2 * POLL_INTERVAL_MS + 100);
    expect(load).toHaveBeenCalledTimes(3);

    const streams = serveStreams();
    await later(POLL_INTERVAL_MS);
    expect(streams).toHaveLength(1);
    const calls = load.mock.calls.length;
    expect(calls).toBeGreaterThanOrEqual(4);
  });

  it('reconnects and catches up after the server closes the stream', async () => {
    const streams = serveStreams();
    const load = vi.fn().mockResolvedValue(undefined);
    stop = keepTaskListFresh(load);
    await later(2_000);
    streams[0].end();
    await later(1_100);
    expect(streams).toHaveLength(2);
    expect(load).toHaveBeenCalledTimes(3);
  });

  it('drops a silent connection', async () => {
    const streams = serveStreams();
    stop = keepTaskListFresh(vi.fn().mockResolvedValue(undefined));
    await later(47_000);
    expect(streams).toHaveLength(2);
  });

  it.each([403, 404])('stops asking for the stream after a %d and keeps polling', async (status) => {
    mockFetch.mockRejectedValue(new ApiError(TASK_EVENTS_PATH, status));
    const load = vi.fn().mockResolvedValue(undefined);
    stop = keepTaskListFresh(load);
    await later(10 * POLL_INTERVAL_MS + 100);
    expect(mockFetch).toHaveBeenCalledTimes(1);
    expect(load).toHaveBeenCalledTimes(11);
  });

  it('closes the stream in a hidden tab and catches up when it is shown', async () => {
    const streams = serveStreams();
    const load = vi.fn().mockResolvedValue(undefined);
    stop = keepTaskListFresh(load);
    await later(2_000);
    setVisibility('hidden');
    await later(3 * POLL_INTERVAL_MS);
    expect(streams[0].aborted()).toBe(true);
    expect(streams).toHaveLength(1);
    expect(load).toHaveBeenCalledTimes(2);
    setVisibility('visible');
    await later(0);
    expect(load).toHaveBeenCalledTimes(3);
    expect(streams).toHaveLength(2);
  });

  it('shares one stream between lists and closes it with the last one', async () => {
    const streams = serveStreams();
    const [first, second] = [vi.fn().mockResolvedValue(undefined), vi.fn().mockResolvedValue(undefined)];
    const stopFirst = keepTaskListFresh(first);
    stop = keepTaskListFresh(second);
    await later(2_000);
    expect(streams).toHaveLength(1);
    streams[0].send(CREATED);
    await later(0);
    expect([first.mock.calls.length, second.mock.calls.length]).toEqual([3, 3]);
    stopFirst();
    expect(streams[0].aborted()).toBe(false);
    stop();
    expect(streams[0].aborted()).toBe(true);
  });
});
