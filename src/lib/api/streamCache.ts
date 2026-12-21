export interface StreamCacheFetchResult<T> {
  value?: T;
  notModified?: boolean;
  etag?: string | null;
  cacheControl?: string | null;
}
interface CacheEntry<T> {
  streamId: string;
  value: T;
  etag: string | null;
  fetchedAt: number;
  freshUntil: number;
  maxAgeMs: number;
}
interface InFlightEntry { streamId: string; promise: Promise<unknown>; }
type StreamFetcher<T> = (etag?: string) => Promise<StreamCacheFetchResult<T>>;
const MAX_CACHE_ENTRIES = 50;
const cache = new Map<string, CacheEntry<unknown>>();
const inFlight = new Map<string, InFlightEntry>();
let cacheEpoch = 0;
const streamEpochs = new Map<string, number>();
export const STREAM_UPDATED_EVENT = "fluxora:stream-updated";

function parseCacheMaxAge(header: string | null | undefined): number | null {
  if (!header || /(?:^|,)\s*no-store(?:\s*(?:,|$))/i.test(header)) return null;
  const match = /(?:^|,)\s*max-age\s*=\s*"?([0-9]+)"?/i.exec(header);
  if (!match) return null;
  const seconds = Number(match[1]);
  return Number.isSafeInteger(seconds) ? seconds * 1000 : null;
}
function touchEntry<T>(key: string, entry: CacheEntry<T>): void {
  cache.delete(key);
  cache.set(key, entry as CacheEntry<unknown>);
}
function readEntry<T>(key: string): CacheEntry<T> | undefined {
  const entry = cache.get(key) as CacheEntry<T> | undefined;
  if (entry) touchEntry(key, entry);
  return entry;
}
function writeEntry<T>(key: string, entry: CacheEntry<T>): void {
  cache.delete(key);
  cache.set(key, entry as CacheEntry<unknown>);
  while (cache.size > MAX_CACHE_ENTRIES) {
    const oldestKey = cache.keys().next().value as string | undefined;
    if (oldestKey === undefined) break;
    cache.delete(oldestKey);
  }
}
function abortError(): DOMException { return new DOMException("Aborted", "AbortError"); }
function waitForCaller<T>(shared: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return shared;
  if (signal.aborted) return Promise.reject(abortError());
  return new Promise<T>((resolve, reject) => {
    let settled = false;
    const cleanup = () => signal.removeEventListener("abort", onAbort);
    const onAbort = () => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(abortError());
    };
    signal.addEventListener("abort", onAbort, { once: true });
    shared.then(
      value => { if (settled) return; settled = true; cleanup(); resolve(value); },
      error => { if (settled) return; settled = true; cleanup(); reject(error); },
    );
  });
}
function applyFetchedValue<T>(key: string, streamId: string, result: StreamCacheFetchResult<T>): T {
  const value = result.value as T;
  const maxAgeMs = parseCacheMaxAge(result.cacheControl);
  if (value === null || value === undefined || maxAgeMs === null) {
    cache.delete(key);
    return value;
  }
  const fetchedAt = Date.now();
  writeEntry(key, {
    streamId, value, etag: result.etag ?? null, fetchedAt,
    freshUntil: fetchedAt + maxAgeMs, maxAgeMs,
  });
  return value;
}
async function fetchAndCache<T>(key: string, streamId: string, fetcher: StreamFetcher<T>): Promise<T> {
  const requestEpoch = cacheEpoch;
  const requestStreamEpoch = streamEpochs.get(streamId) ?? 0;
  const isInvalidated = () =>
    requestEpoch !== cacheEpoch ||
    requestStreamEpoch !== (streamEpochs.get(streamId) ?? 0);
  const previous = readEntry<T>(key);
  const result = await fetcher(previous?.etag ?? undefined);
  if (isInvalidated()) return getCachedStream(key, streamId, fetcher);
  if (!result.notModified) return applyFetchedValue(key, streamId, result);
  if (!previous) {
    const unconditional = await fetcher(undefined);
    if (isInvalidated()) return getCachedStream(key, streamId, fetcher);
    if (unconditional.notModified) throw new Error("Stream API returned 304 without a cached representation.");
    return applyFetchedValue(key, streamId, unconditional);
  }
  // The backend omits Cache-Control on 304; preserve the validated response's TTL.
  const maxAgeMs = result.cacheControl == null ? previous.maxAgeMs : parseCacheMaxAge(result.cacheControl);
  if (maxAgeMs === null) cache.delete(key);
  else {
    const fetchedAt = Date.now();
    writeEntry(key, {
      ...previous, etag: result.etag ?? previous.etag, fetchedAt,
      freshUntil: fetchedAt + maxAgeMs, maxAgeMs,
    });
  }
  return previous.value;
}
export function getCachedStream<T>(key: string, streamId: string, fetcher: StreamFetcher<T>, signal?: AbortSignal): Promise<T> {
  const existing = readEntry<T>(key);
  if (existing && Date.now() < existing.freshUntil) return waitForCaller(Promise.resolve(existing.value), signal);
  let pending = inFlight.get(key);
  if (!pending) {
    const promise = fetchAndCache(key, streamId, fetcher);
    pending = { streamId, promise };
    inFlight.set(key, pending);
    void promise.finally(() => {
      if (inFlight.get(key)?.promise === promise) inFlight.delete(key);
    }).catch(() => {});
  }
  return waitForCaller(pending.promise as Promise<T>, signal);
}
export function invalidateStreamCache(streamId?: string): void {
  if (streamId === undefined) {
    cacheEpoch += 1;
    streamEpochs.clear();
    cache.clear();
    inFlight.clear();
    return;
  }
  streamEpochs.set(streamId, (streamEpochs.get(streamId) ?? 0) + 1);
  for (const [key, entry] of cache) if (entry.streamId === streamId) cache.delete(key);
  for (const [key, entry] of inFlight) if (entry.streamId === streamId) inFlight.delete(key);
}
if (typeof window !== "undefined") {
  window.addEventListener(STREAM_UPDATED_EVENT, event => {
    const detail = (event as CustomEvent<{ streamId?: unknown }>).detail;
    invalidateStreamCache(typeof detail?.streamId === "string" ? detail.streamId : undefined);
  });
}
