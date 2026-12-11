import logger from "../logger.js";

export class RedisStore {
  constructor({ url, prefix }) {
    this.url = url;
    this.prefix = prefix;
    this.clientPromise = null;
  }

  client() {
    if (!this.clientPromise) {
      this.clientPromise = import("ioredis").then(({ default: Redis }) => {
        const client = new Redis(this.url, {
          maxRetriesPerRequest: 1,
          enableOfflineQueue: false,
        });
        client.on("error", (error) =>
          logger.warn("Redis cache error", { error: error.message }),
        );
        return client;
      });
    }
    return this.clientPromise;
  }

  async get(key) {
    const client = await this.client();
    return client.get(this.prefix + key);
  }

  async set(key, value, ttlSeconds) {
    const client = await this.client();
    await client.set(this.prefix + key, value, "EX", ttlSeconds);
    return true;
  }

  async delete(key) {
    const client = await this.client();
    await client.del(this.prefix + key);
  }

  async deleteByPrefix(prefix) {
    const client = await this.client();
    const stream = client.scanStream({
      match: `${this.prefix}${prefix}*`,
      count: 100,
    });
    for await (const keys of stream) {
      if (keys.length) await client.unlink(...keys);
    }
  }

  async clear() {
    await this.deleteByPrefix("");
  }

  stats() {
    return { driver: "redis" };
  }
}
