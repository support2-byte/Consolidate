import logger from "../logger.js";
import { MemoryStore } from "./memoryStore.js";
import { RedisStore } from "./redisStore.js";

const enabled = process.env.CACHE_ENABLED !== "false";

const buildStore = () => {
  if (process.env.CACHE_DRIVER === "redis") {
    if (process.env.REDIS_URL) {
      return new RedisStore({
        url: process.env.REDIS_URL,
        prefix: process.env.CACHE_PREFIX || "rgsl:",
      });
    }
    logger.error("CACHE_DRIVER=redis but REDIS_URL is missing, using memory");
  }
  return new MemoryStore({
    maxEntries: Number(process.env.CACHE_MAX_ENTRIES) || 500,
    maxBytes: (Number(process.env.CACHE_MAX_MB) || 20) * 1024 * 1024,
    maxEntryBytes: (Number(process.env.CACHE_MAX_ENTRY_KB) || 1024) * 1024,
  });
};

const store = buildStore();
const inflight = new Map();

const safe = async (label, fn, fallback) => {
  try {
    return await fn();
  } catch (error) {
    logger.warn(`Cache ${label} failed`, { error: error.message });
    return fallback;
  }
};

export const cache = {
  enabled,

  getRaw: (key) => (enabled ? safe("get", () => store.get(key), null) : null),

  setRaw: (key, value, ttlSeconds) =>
    enabled
      ? safe("set", () => store.set(key, value, ttlSeconds), false)
      : false,

  delete: (key) => safe("delete", () => store.delete(key), undefined),

  invalidate: (group) =>
    safe("invalidate", () => store.deleteByPrefix(`${group}:`), undefined),

  clear: () => safe("clear", () => store.clear(), undefined),

  stats: () => store.stats(),

  async wrap(key, ttlSeconds, loader) {
    if (!enabled) return loader();
    const hit = await this.getRaw(key);
    if (hit !== null) return JSON.parse(hit);
    if (inflight.has(key)) return inflight.get(key);
    const pending = (async () => {
      const value = await loader();
      if (value !== undefined) {
        await this.setRaw(key, JSON.stringify(value), ttlSeconds);
      }
      return value;
    })().finally(() => inflight.delete(key));
    inflight.set(key, pending);
    return pending;
  },
};
