import { cache } from "../lib/cache/index.js";

export const cacheRoute = (group, ttlSeconds) => async (req, res, next) => {
  if (!cache.enabled || req.method !== "GET") return next();

  const key = `${group}:${req.originalUrl}`;
  const hit = await cache.getRaw(key);
  if (hit !== null) {
    res.set("X-Cache", "HIT");
    return res.status(200).type("application/json").send(hit);
  }

  res.set("X-Cache", "MISS");
  const originalJson = res.json.bind(res);
  res.json = (body) => {
    if (res.statusCode === 200) {
      cache.setRaw(key, JSON.stringify(body), ttlSeconds);
    }
    return originalJson(body);
  };
  return next();
};

export const invalidateCache =
  (...groups) =>
  (req, res, next) => {
    const clear = () => Promise.all(groups.map((g) => cache.invalidate(g)));
    const originalJson = res.json.bind(res);
    res.json = (body) => {
      if (res.statusCode >= 400) return originalJson(body);
      clear().then(() => originalJson(body));
      return res;
    };
    res.on("finish", () => {
      if (res.statusCode < 400) clear();
    });
    next();
  };
