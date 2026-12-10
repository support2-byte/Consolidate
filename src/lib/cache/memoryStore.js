export class MemoryStore {
  constructor({ maxEntries, maxBytes, maxEntryBytes }) {
    this.maxEntries = maxEntries;
    this.maxBytes = maxBytes;
    this.maxEntryBytes = maxEntryBytes;
    this.map = new Map();
    this.bytes = 0;
    setInterval(() => this.sweep(), 60 * 1000).unref();
  }

  async get(key) {
    const entry = this.map.get(key);
    if (!entry) return null;
    if (entry.expiresAt <= Date.now()) {
      this.remove(key);
      return null;
    }
    this.map.delete(key);
    this.map.set(key, entry);
    return entry.value;
  }

  async set(key, value, ttlSeconds) {
    const size = Buffer.byteLength(value) + key.length;
    if (size > this.maxEntryBytes) return false;
    this.remove(key);
    this.map.set(key, {
      value,
      size,
      expiresAt: Date.now() + ttlSeconds * 1000,
    });
    this.bytes += size;
    this.evict();
    return true;
  }

  async delete(key) {
    this.remove(key);
  }

  async deleteByPrefix(prefix) {
    for (const key of [...this.map.keys()]) {
      if (key.startsWith(prefix)) this.remove(key);
    }
  }

  async clear() {
    this.map.clear();
    this.bytes = 0;
  }

  stats() {
    return { entries: this.map.size, bytes: this.bytes };
  }

  remove(key) {
    const entry = this.map.get(key);
    if (!entry) return;
    this.bytes -= entry.size;
    this.map.delete(key);
  }

  evict() {
    while (this.map.size > this.maxEntries || this.bytes > this.maxBytes) {
      const oldest = this.map.keys().next().value;
      if (oldest === undefined) break;
      this.remove(oldest);
    }
  }

  sweep() {
    const now = Date.now();
    for (const [key, entry] of this.map) {
      if (entry.expiresAt <= now) this.remove(key);
    }
  }
}
