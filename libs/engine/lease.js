/**
 * Single-writer lease for rollup / compensate.
 * Portable CAS on rollup_lease row — same semantics on PostgreSQL / MySQL / SQLite.
 * No dialect-specific "single process" fallback when storage is configured.
 */
class SingleWriterLease {
  constructor({ storage, leaseKey, instanceId, ttlMs = 15000, log }) {
    this.storage = storage;
    this.leaseKey = leaseKey || 'default';
    this.instanceId = instanceId;
    this.ttlMs = ttlMs;
    this.log = log || console;
    this.held = false;
  }

  async tryAcquire() {
    if (!this.storage?.tryAcquireLease) {
      // In-memory engines (no DB): process-local only
      this.held = true;
      return true;
    }
    try {
      const ok = await this.storage.tryAcquireLease(this.leaseKey, this.instanceId, this.ttlMs);
      this.held = ok;
      return ok;
    } catch (err) {
      this.log.error?.({ err }, 'lease acquire failed');
      this.held = false;
      return false;
    }
  }

  async renew() {
    if (!this.held) return false;
    if (!this.storage?.renewLease) return this.tryAcquire();
    try {
      const ok = await this.storage.renewLease(this.leaseKey, this.instanceId, this.ttlMs);
      this.held = ok;
      return ok;
    } catch (err) {
      this.log.error?.({ err }, 'lease renew failed');
      this.held = false;
      return false;
    }
  }

  async release() {
    if (!this.storage?.releaseLease) {
      this.held = false;
      return;
    }
    try {
      if (this.held) {
        await this.storage.releaseLease(this.leaseKey, this.instanceId);
      }
    } catch (err) {
      this.log.error?.({ err }, 'lease release failed');
    } finally {
      this.held = false;
    }
  }
}

module.exports = { SingleWriterLease };
