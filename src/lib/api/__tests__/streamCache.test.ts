import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  getCachedStream, invalidateStreamCache, STREAM_UPDATED_EVENT,
  type StreamCacheFetchResult,
} from "../streamCache";
const record = { id: "STR-1", status: "Completed" };
function cacheable<T>(value: T, extra: Partial<StreamCacheFetchResult<T>> = {}): StreamCacheFetchResult<T> {
  return { value, etag: 'W/"stream-v1"', cacheControl: "public, max-age=60", ...extra };
}
beforeEach(() => invalidateStreamCache());
afterEach(() => { invalidateStreamCache(); vi.useRealTimers(); vi.restoreAllMocks(); });

describe("streamCache", () => {
  it("deduplicates concurrent reads and isolates each caller's abort signal", async () => {
    let resolveFetch!: (value: StreamCacheFetchResult<typeof record>) => void;
    const fetcher = vi.fn(() => new Promise<StreamCacheFetchResult<typeof record>>(resolve => { resolveFetch = resolve; }));
    const controller = new AbortController();
    const aborted = getCachedStream("scope-a", "STR-1", fetcher, controller.signal);
    const active = getCachedStream("scope-a", "STR-1", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(1);
    controller.abort();
    await expect(aborted).rejects.toMatchObject({ name: "AbortError" });
    resolveFetch(cacheable(record, { cacheControl: "private, no-store" }));
    await expect(active).resolves.toEqual(record);
  });

  it("serves a fresh representation without another request", async () => {
    const fetcher = vi.fn().mockResolvedValue(cacheable(record));
    await getCachedStream("fresh", "STR-1", fetcher);
    await expect(getCachedStream("fresh", "STR-1", fetcher)).resolves.toEqual(record);
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it("revalidates expired data with ETag and reuses the cached representation on 304", async () => {
    vi.useFakeTimers(); vi.setSystemTime(new Date(0));
    const fetcher = vi.fn().mockResolvedValueOnce(cacheable(record)).mockResolvedValueOnce({
      notModified: true, etag: 'W/"stream-v1"', cacheControl: null,
    });
    await getCachedStream("etag", "STR-1", fetcher);
    await vi.advanceTimersByTimeAsync(60_001);
    await expect(getCachedStream("etag", "STR-1", fetcher)).resolves.toEqual(record);
    expect(fetcher).toHaveBeenNthCalledWith(2, 'W/"stream-v1"');
    await getCachedStream("etag", "STR-1", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("uses a max-age supplied by the 304 response", async () => {
    vi.useFakeTimers(); vi.setSystemTime(new Date(0));
    const fetcher = vi.fn()
      .mockResolvedValueOnce(cacheable(record, { cacheControl: "public, max-age=0" }))
      .mockResolvedValueOnce({ notModified: true, cacheControl: "public, max-age=120" });
    await getCachedStream("etag-refresh", "STR-1", fetcher);
    await getCachedStream("etag-refresh", "STR-1", fetcher);
    await getCachedStream("etag-refresh", "STR-1", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("retries without a validator when 304 has no cached representation", async () => {
    const fetcher = vi.fn().mockResolvedValueOnce({ notModified: true }).mockResolvedValueOnce(cacheable(record));
    await expect(getCachedStream("missing-304", "STR-1", fetcher)).resolves.toEqual(record);
    expect(fetcher).toHaveBeenNthCalledWith(1, undefined);
    expect(fetcher).toHaveBeenNthCalledWith(2, undefined);
  });

  it("rejects repeated 304 responses without a cached representation", async () => {
    const fetcher = vi.fn().mockResolvedValue({ notModified: true });
    await expect(getCachedStream("invalid-304", "STR-1", fetcher)).rejects.toThrow("304 without a cached representation");
  });

  it.each(["private, no-store", "private", null])("does not retain response with Cache-Control %s", async cacheControl => {
    const fetcher = vi.fn().mockResolvedValue(cacheable(record, { cacheControl }));
    await getCachedStream("uncacheable", "STR-1", fetcher);
    await getCachedStream("uncacheable", "STR-1", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("does not retain null or absent values", async () => {
    const nullFetcher = vi.fn().mockResolvedValue({ value: null, cacheControl: "public, max-age=60" });
    await getCachedStream("null", "STR-1", nullFetcher);
    await getCachedStream("null", "STR-1", nullFetcher);
    expect(nullFetcher).toHaveBeenCalledTimes(2);
    const absentFetcher = vi.fn().mockResolvedValue({ cacheControl: "public, max-age=60" });
    await getCachedStream("absent", "STR-1", absentFetcher);
    await getCachedStream("absent", "STR-1", absentFetcher);
    expect(absentFetcher).toHaveBeenCalledTimes(2);
  });

  it("does not retain unsafe max-age values", async () => {
    const fetcher = vi.fn().mockResolvedValue(cacheable(record, { cacheControl: "public, max-age=99999999999999999999" }));
    await getCachedStream("unsafe-age", "STR-1", fetcher);
    await getCachedStream("unsafe-age", "STR-1", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("removes an old entry if a 304 response changes policy to no-store", async () => {
    vi.useFakeTimers(); vi.setSystemTime(new Date(0));
    const fetcher = vi.fn()
      .mockResolvedValueOnce(cacheable(record, { cacheControl: "public, max-age=0" }))
      .mockResolvedValueOnce({ notModified: true, cacheControl: "private, no-store" })
      .mockResolvedValueOnce(cacheable(record));
    await getCachedStream("304-no-store", "STR-1", fetcher);
    await getCachedStream("304-no-store", "STR-1", fetcher);
    await getCachedStream("304-no-store", "STR-1", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(3);
  });

  it("invalidates only one stream and leaves other entries fresh", async () => {
    const first = vi.fn().mockResolvedValue(cacheable({ id: "STR-1" }));
    const second = vi.fn().mockResolvedValue(cacheable({ id: "STR-2" }));
    await getCachedStream("key-1", "STR-1", first);
    await getCachedStream("key-2", "STR-2", second);
    invalidateStreamCache("STR-1");
    await getCachedStream("key-2", "STR-2", second);
    await getCachedStream("key-1", "STR-1", first);
    expect(first).toHaveBeenCalledTimes(2);
    expect(second).toHaveBeenCalledTimes(1);
  });

  it("invalidates on a stream-specific live update event", async () => {
    const fetcher = vi.fn().mockResolvedValue(cacheable(record));
    await getCachedStream("live", "STR-1", fetcher);
    window.dispatchEvent(new CustomEvent(STREAM_UPDATED_EVENT, { detail: { streamId: "STR-1" } }));
    await getCachedStream("live", "STR-1", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("clears all entries on an unscoped live update event", async () => {
    const fetcher = vi.fn().mockResolvedValue(cacheable(record));
    await getCachedStream("live-all", "STR-1", fetcher);
    window.dispatchEvent(new CustomEvent(STREAM_UPDATED_EVENT));
    await getCachedStream("live-all", "STR-1", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("restarts a pending read after invalidation to discard the old response", async () => {
    let resolveOld!: (value: StreamCacheFetchResult<typeof record>) => void;
    const fetcher = vi.fn()
      .mockImplementationOnce(() => new Promise<StreamCacheFetchResult<typeof record>>(resolve => { resolveOld = resolve; }))
      .mockResolvedValueOnce(cacheable({ id: "STR-1", status: "fresh" }));
    const pending = getCachedStream("race", "STR-1", fetcher);
    invalidateStreamCache("STR-1");
    resolveOld(cacheable({ id: "STR-1", status: "stale" }));
    await expect(pending).resolves.toEqual({ id: "STR-1", status: "fresh" });
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("does not restart an unrelated pending read after targeted invalidation", async () => {
    let resolvePending!: (value: StreamCacheFetchResult<{ id: string }>) => void;
    const unrelatedFetcher = vi.fn(
      () => new Promise<StreamCacheFetchResult<{ id: string }>>(resolve => {
        resolvePending = resolve;
      }),
    );
    const pending = getCachedStream("unrelated-pending", "STR-UNRELATED", unrelatedFetcher);
    const targetFetcher = vi.fn().mockResolvedValue(cacheable({ id: "STR-TARGET" }));
    await getCachedStream("target", "STR-TARGET", targetFetcher);

    invalidateStreamCache("STR-TARGET");
    resolvePending(cacheable({ id: "STR-UNRELATED" }));

    await expect(pending).resolves.toEqual({ id: "STR-UNRELATED" });
    expect(unrelatedFetcher).toHaveBeenCalledTimes(1);
  });

  it("evicts the least recently used entry at capacity", async () => {
    const fetcher = vi.fn(async () => cacheable(record));
    for (let i = 0; i < 51; i += 1) await getCachedStream("lru-" + i, "STR-" + i, fetcher);
    const beforeOldest = fetcher.mock.calls.length;
    await getCachedStream("lru-0", "STR-0", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(beforeOldest + 1);
    const beforeNewest = fetcher.mock.calls.length;
    await getCachedStream("lru-50", "STR-50", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(beforeNewest);
  });

  it("removes rejected requests from the in-flight map so they can retry", async () => {
    const fetcher = vi.fn().mockRejectedValueOnce(new Error("temporary failure")).mockResolvedValueOnce(cacheable(record));
    await expect(getCachedStream("retry", "STR-1", fetcher)).rejects.toThrow("temporary failure");
    await expect(getCachedStream("retry", "STR-1", fetcher)).resolves.toEqual(record);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("rejects an already-aborted caller even when the record is cached", async () => {
    const fetcher = vi.fn().mockResolvedValue(cacheable(record));
    await getCachedStream("pre-abort", "STR-1", fetcher);
    const controller = new AbortController(); controller.abort();
    await expect(getCachedStream("pre-abort", "STR-1", fetcher, controller.signal)).rejects.toMatchObject({ name: "AbortError" });
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it("clears all records when invalidated without a stream id", async () => {
    const fetcher = vi.fn().mockResolvedValue(cacheable(record));
    await getCachedStream("clear-all", "STR-1", fetcher);
    invalidateStreamCache();
    await getCachedStream("clear-all", "STR-1", fetcher);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });
});
