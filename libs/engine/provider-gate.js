/**
 * Gauge provider gate: timeout 200ms, concurrency 4, circuit open 30s.
 */
class ProviderGate {
  constructor(options = {}) {
    this.timeoutMs = options.timeoutMs ?? 200;
    this.concurrency = options.concurrency ?? 4;
    this.circuitMs = options.circuitMs ?? 30_000;
    this.failureThreshold = options.failureThreshold ?? 3;
    this._inflight = 0;
    this._waiters = [];
    this._circuits = new Map(); // key -> { openUntil, failures }
  }

  _circuit(key) {
    let c = this._circuits.get(key);
    if (!c) {
      c = { openUntil: 0, failures: 0 };
      this._circuits.set(key, c);
    }
    return c;
  }

  isOpen(key) {
    const c = this._circuit(key);
    return Date.now() < c.openUntil;
  }

  async _acquire() {
    if (this._inflight < this.concurrency) {
      this._inflight += 1;
      return;
    }
    await new Promise(resolve => this._waiters.push(resolve));
  }

  _release() {
    // Hand the free slot directly to a waiter. Decrementing first lets a new
    // caller slip in and exceed `concurrency`.
    const next = this._waiters.shift();
    if (next) next();
    else this._inflight -= 1;
  }

  async run(key, fn) {
    const c = this._circuit(key);
    if (Date.now() < c.openUntil) {
      const err = new Error('provider circuit open');
      err.code = 'E_PROVIDER_CIRCUIT';
      throw err;
    }
    await this._acquire();
    const controller = new AbortController();
    let timer = null;
    try {
      const result = await Promise.race([
        Promise.resolve().then(() => fn({ signal: controller.signal })),
        new Promise((_, rej) => {
          timer = setTimeout(() => {
            controller.abort();
            rej(
              Object.assign(new Error('provider timeout'), {
                code: 'E_PROVIDER_TIMEOUT'
              })
            );
          }, this.timeoutMs);
        })
      ]);
      c.failures = 0;
      return result;
    } catch (err) {
      c.failures += 1;
      if (c.failures >= this.failureThreshold) {
        c.openUntil = Date.now() + this.circuitMs;
        c.failures = 0;
      }
      throw err;
    } finally {
      if (timer) clearTimeout(timer);
      this._release();
    }
  }
}

module.exports = { ProviderGate };
