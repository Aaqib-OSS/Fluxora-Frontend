// @vitest-environment node
import { describe, expect, it } from "vitest";
import { getCachedStream, invalidateStreamCache } from "../streamCache";

describe("streamCache outside a browser", () => {
  it("keeps the cache import safe when window is unavailable", async () => {
    invalidateStreamCache();
    const value = { id: "STR-NODE" };
    const result = await getCachedStream("node-scope", "STR-NODE", async () => ({
      value,
      cacheControl: "public, max-age=60",
    }));
    expect(result).toEqual(value);
    invalidateStreamCache();
  });
});
