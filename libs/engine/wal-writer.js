const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
function crc32c(buf) {
  // lightweight checksum (not true crc32c, but stable for corruption detection)
  let c = 0;
  for (let i = 0; i < buf.length; i++) c = (c + buf[i] * (i + 1)) >>> 0;
  return c;
}

class WalWriter {
  constructor(options = {}) {
    this.walDir = options.walDir;
    this.batchBytes = options.batchBytes ?? 64 * 1024;
    this.batchMs = options.batchMs ?? 10;
    this.fsyncInterval = options.walFsyncInterval ?? 1000;
    this.ring = options.ring;
    this.stats = options.stats || null;
    this.log = options.log || console;
    this.seq = 0;
    this.checkpointSequence = 0;
    this.pending = [];
    this.pendingBytes = 0;
    this.timer = null;
    this.fsyncTimer = null;
    this.fd = null;
    this.filePath = null;
    this.checkpointPath = null;
    this.lastFsyncAt = Date.now();
    this.closed = false;
    this.corruptSegments = 0;
  }

  async open() {
    if (!this.walDir) return;
    await fsp.mkdir(this.walDir, { recursive: true });
    this.filePath = path.join(this.walDir, 'wal.log');
    this.checkpointPath = path.join(this.walDir, 'checkpoint.json');
    this.checkpointSequence = await this.loadCheckpoint();
    this.fd = await fsp.open(this.filePath, 'a+');
    await this._restoreSeq();
    this.timer = setInterval(() => this.flush().catch(() => {}), this.batchMs);
    if (this.timer.unref) this.timer.unref();
    this.fsyncTimer = setInterval(() => this.fsync().catch(() => {}), this.fsyncInterval);
    if (this.fsyncTimer.unref) this.fsyncTimer.unref();
  }

  async loadCheckpoint() {
    if (!this.checkpointPath || !fs.existsSync(this.checkpointPath)) return 0;
    try {
      const raw = JSON.parse(await fsp.readFile(this.checkpointPath, 'utf8'));
      return Number(raw.sequence) || 0;
    } catch {
      return 0;
    }
  }

  async persistCheckpoint(sequence) {
    if (!this.checkpointPath) return;
    this.checkpointSequence = Math.max(this.checkpointSequence, Number(sequence) || 0);
    await fsp.writeFile(this.checkpointPath, JSON.stringify({ sequence: this.checkpointSequence, updatedAt: Date.now() }), 'utf8');
  }

  /**
   * Rewrite WAL keeping only records with seq > throughSeq (truncate applied prefix).
   */
  async truncateThrough(throughSeq) {
    if (!this.filePath || !fs.existsSync(this.filePath)) return { kept: 0 };
    await this.flush();
    if (this.fd) {
      await this.fd.close();
      this.fd = null;
    }
    const content = await fsp.readFile(this.filePath, 'utf8');
    const lines = content.split('\n').filter(Boolean);
    const kept = [];
    for (const line of lines) {
      try {
        const rec = JSON.parse(line);
        if (rec.seq > throughSeq) kept.push(line);
      } catch {
        /* drop corrupt */
      }
    }
    const tmp = `${this.filePath}.tmp`;
    await fsp.writeFile(tmp, kept.length ? `${kept.join('\n')}\n` : '', 'utf8');
    await fsp.rename(tmp, this.filePath);
    this.fd = await fsp.open(this.filePath, 'a+');
    await this.persistCheckpoint(throughSeq);
    return { kept: kept.length };
  }

  async _restoreSeq() {
    // seq must be monotonic across truncate + restart. After truncateThrough empties
    // the WAL (kept=0), a fresh file has no records to derive seq from — without this
    // floor, seq restarts at 0 and every new write (seq 1..n) is <= the persisted
    // checkpoint, so readAfter() filters them all out and recent data is lost forever.
    this.seq = Math.max(this.seq, this.checkpointSequence || 0);
    if (!this.filePath || !fs.existsSync(this.filePath)) return;
    const content = await fsp.readFile(this.filePath, 'utf8');
    const lines = content.split('\n').filter(Boolean);
    for (const line of lines) {
      try {
        const rec = JSON.parse(line);
        if (rec.seq > this.seq) this.seq = rec.seq;
      } catch {
        this.corruptSegments += 1;
      }
    }
  }

  enqueueFromRing() {
    if (!this.ring) return;
    const items = this.ring.drain(10000);
    for (const item of items) {
      this.seq += 1;
      const bodyObj = {
        v: 2,
        seq: this.seq,
        ts: item.ts,
        seriesKey: item.seriesKey,
        kind: item.kind,
        payload: item.payload
      };
      const bodyStr = JSON.stringify(bodyObj);
      const rec = { ...bodyObj, crc32c: crc32c(Buffer.from(bodyStr, 'utf8')) };
      const line = JSON.stringify(rec);
      this.pending.push(line);
      this.pendingBytes += Buffer.byteLength(line, 'utf8') + 1;
    }
    this.stats?.set('wal_pending_bytes', this.pendingBytes);
  }

  async flush() {
    this.enqueueFromRing();
    if (!this.fd || this.pending.length === 0) return this.seq;
    const chunk = `${this.pending.join('\n')}\n`;
    this.pending = [];
    this.pendingBytes = 0;
    await this.fd.write(chunk, null, 'utf8');
    return this.seq;
  }

  /**
   * Drop WAL records that are expired (ts < beforeTs) and, if maxBytes is set,
   * trim the oldest retained records until the file fits the budget. Rewrites
   * the file atomically. Used in WAL-only mode (no durable storage) so the WAL
   * does not grow forever. Never advances the durable checkpoint: callers must
   * flush pending records before calling (pending lines are not in the file).
   */
  async pruneOldRecords({ beforeTs = null, maxBytes = Infinity } = {}) {
    if (!this.filePath || !fs.existsSync(this.filePath)) return { dropped: 0, kept: 0 };
    const content = await fsp.readFile(this.filePath, 'utf8');
    const lines = content.split('\n').filter(Boolean);
    if (!lines.length) return { dropped: 0, kept: 0 };

    const keptByTime = [];
    let dropped = 0;
    for (const line of lines) {
      let rec;
      try {
        rec = JSON.parse(line);
      } catch {
        dropped += 1; // corrupt lines can never be replayed anyway
        continue;
      }
      if (beforeTs != null && rec.ts != null && Number(rec.ts) < beforeTs) {
        dropped += 1;
        continue;
      }
      keptByTime.push(line);
    }

    let kept = keptByTime;
    if (Number.isFinite(maxBytes) && maxBytes > 0) {
      let bytes = 0;
      const reversed = [];
      for (let i = keptByTime.length - 1; i >= 0; i -= 1) {
        const n = Buffer.byteLength(keptByTime[i], 'utf8') + 1;
        if (bytes + n > maxBytes && reversed.length) {
          dropped += i + 1;
          break;
        }
        reversed.push(keptByTime[i]);
        bytes += n;
      }
      kept = reversed.reverse();
    }

    if (dropped === 0) return { dropped: 0, kept: kept.length };
    if (this.fd) {
      await this.fd.close();
      this.fd = null;
    }
    const tmp = `${this.filePath}.tmp`;
    await fsp.writeFile(tmp, kept.length ? `${kept.join('\n')}\n` : '', 'utf8');
    await fsp.rename(tmp, this.filePath);
    this.fd = await fsp.open(this.filePath, 'a+');
    return { dropped, kept: kept.length };
  }

  async fsync() {
    const startedAt = Date.now();
    await this.flush();
    if (this.fd) {
      await this.fd.sync();
      this.lastFsyncAt = Date.now();
    }
    this.stats?.set('wal_fsync_duration_seconds', (Date.now() - startedAt) / 1000);
  }

  /**
   * Read WAL records after sequence.
   * When bounded (maxRecords/maxBytes), prefer NEWEST records so active windows survive pile-up.
   */
  async readAfter(sequence, { maxRecords = Infinity, maxBytes = Infinity, preferNewest = true } = {}) {
    if (!this.filePath || !fs.existsSync(this.filePath)) {
      return { records: [], truncated: false, corruptWindows: [], skipped: [] };
    }
    const content = await fsp.readFile(this.filePath, 'utf8');
    const lines = content.split('\n').filter(Boolean);
    const all = [];
    const corruptWindows = [];
    for (const line of lines) {
      try {
        const rec = JSON.parse(line);
        const crc = rec.crc32c;
        const bodyObj = {
          v: rec.v,
          seq: rec.seq,
          ts: rec.ts,
          seriesKey: rec.seriesKey,
          kind: rec.kind,
          payload: rec.payload
        };
        const got = crc32c(Buffer.from(JSON.stringify(bodyObj), 'utf8'));
        if (crc !== got) {
          this.corruptSegments += 1;
          if (rec.seriesKey != null && rec.ts != null) {
            corruptWindows.push({
              seriesKey: rec.seriesKey,
              windowStart: Math.floor(Number(rec.ts) / 60000) * 60000
            });
          }
          continue;
        }
        if (rec.seq <= sequence) continue;
        all.push(rec);
      } catch {
        this.corruptSegments += 1;
      }
    }

    let truncated = false;
    let records = all;
    if (Number.isFinite(maxRecords) && all.length > maxRecords) {
      truncated = true;
      records = preferNewest ? all.slice(-maxRecords) : all.slice(0, maxRecords);
    }
    if (Number.isFinite(maxBytes) && maxBytes > 0) {
      let bytes = 0;
      const sized = [];
      const iter = preferNewest ? [...records].reverse() : records;
      for (const rec of iter) {
        const n = Buffer.byteLength(JSON.stringify(rec), 'utf8');
        if (bytes + n > maxBytes && sized.length) {
          truncated = true;
          break;
        }
        sized.push(rec);
        bytes += n;
      }
      records = preferNewest ? sized.reverse() : sized;
    }
    // Windows dropped by the bounded replay must be surfaced as incomplete —
    // never silently treated as complete/zero.
    let skipped = [];
    if (truncated) {
      const keptSeqs = new Set(records.map(rec => rec.seq));
      skipped = all.filter(rec => !keptSeqs.has(rec.seq)).map(rec => ({ seriesKey: rec.seriesKey, ts: rec.ts }));
    }
    return { records, truncated, corruptWindows, skipped, totalCandidates: all.length };
  }

  async close() {
    this.closed = true;
    if (this.timer) clearInterval(this.timer);
    if (this.fsyncTimer) clearInterval(this.fsyncTimer);
    await this.fsync();
    if (this.fd) await this.fd.close();
    this.fd = null;
  }
}

module.exports = { WalWriter, crc32c };
