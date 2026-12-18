const { formatData, formatEvent } = require('../common/sse-format');

const DEFAULT_HEARTBEAT_INTERVAL = 30000;
const DEFAULT_MAX_DURATION = 30 * 60 * 1000;

const SSE_HEADERS = {
  'Content-Type': 'text/event-stream',
  'Cache-Control': 'no-cache',
  Connection: 'keep-alive',
  'X-Accel-Buffering': 'no'
};

/**
 * SSE transport as a first-class engine capability (v2 §7.6).
 *
 * Reinstates the v1 sse-stream service (heartbeat / disconnect cleanup /
 * backpressure / max duration / aligned-window cache) as a plain factory,
 * decoupled from `fastify.<name>.services`. The engine exposes `sse.send`
 * and `sse.runTask`; transport details stay inside the package while the
 * business side only supplies `fetchData`.
 *
 * @param {object} options
 * @param {object} [options.cache] - KV store { get(key), set(key, value) } for shared fetchData
 * @param {object} [options.log] - fallback logger when reply.log is absent
 * @returns {{ send: Function, runTask: Function }}
 */
function createSse(options = {}) {
  const cache = options.cache || null;
  const fallbackLog = options.log || console;

  const assertPositive = (value, label) => {
    const n = Number(value);
    if (!Number.isFinite(n) || n <= 0) {
      throw new TypeError(`sse.${label} must be a positive number`);
    }
    return n;
  };

  const getCacheKey = (name, params, intervalSeconds) => {
    const intervalMs = assertPositive(intervalSeconds, 'interval') * 1000;
    const truncatedTime = Math.floor(Date.now() / intervalMs) * intervalMs;
    const sortedParams =
      params && typeof params === 'object' && !Array.isArray(params)
        ? Object.keys(params)
            .sort()
            .reduce((acc, key) => {
              acc[key] = params[key];
              return acc;
            }, {})
        : params;
    return `statistics:sse:${name}:${JSON.stringify(sortedParams)}:${truncatedTime}`;
  };

  const getOrFetchData = async (name, params, fetchData, intervalSeconds) => {
    if (!cache) return await fetchData(params);
    const cacheKey = getCacheKey(name, params, intervalSeconds);
    const cached = await cache.get(cacheKey);
    if (cached !== null && cached !== undefined) return cached;
    const data = await fetchData(params);
    await cache.set(cacheKey, data);
    return data;
  };

  const beginStream = (reply, { heartbeatInterval } = {}) => {
    const res = reply.raw;
    const log = reply.log || fallbackLog;

    reply.hijack();
    const replyHeaders = reply.getHeaders();
    for (const [headerName, value] of Object.entries(replyHeaders || {})) {
      res.setHeader(headerName, value);
    }
    res.writeHead(200, SSE_HEADERS);

    let isConnected = true;
    let heartbeatTimer = null;
    const closeCallbacks = [];
    // Backpressure: write() returning false means "wait for drain", not "client
    // is gone". Queue a bounded number of chunks instead of dropping the stream.
    const pendingChunks = [];
    let draining = false;
    const maxPendingChunks = 100;

    const flushPending = () => {
      draining = false;
      if (!isConnected || res.writableEnded) return;
      while (pendingChunks.length) {
        const chunk = pendingChunks.shift();
        if (!res.write(chunk)) {
          res.once('drain', flushPending);
          draining = true;
          break;
        }
      }
    };

    const cleanup = () => {
      if (!isConnected) return;
      isConnected = false;
      res.off('drain', flushPending);
      pendingChunks.length = 0;
      if (heartbeatTimer) {
        clearInterval(heartbeatTimer);
        heartbeatTimer = null;
      }
      for (const cb of closeCallbacks) {
        try {
          cb();
        } catch (err) {
          log.error?.({ err }, 'SSE close callback error');
        }
      }
      closeCallbacks.length = 0;
      if (!res.writableEnded) res.end();
    };

    const safeWrite = data => {
      if (!isConnected || res.writableEnded) return false;
      if (draining) {
        pendingChunks.push(data);
        if (pendingChunks.length > maxPendingChunks) {
          log.warn?.('SSE backpressure queue full, closing stream');
          cleanup();
          return false;
        }
        return true;
      }
      if (!res.write(data)) {
        res.once('drain', flushPending);
        draining = true;
      }
      return true;
    };

    heartbeatTimer = setInterval(
      () => {
        if (!isConnected || res.writableEnded) {
          cleanup();
          return;
        }
        safeWrite(': heartbeat\n\n');
      },
      assertPositive(heartbeatInterval ?? DEFAULT_HEARTBEAT_INTERVAL, 'heartbeatInterval')
    );
    if (heartbeatTimer.unref) heartbeatTimer.unref();

    res.on('close', () => {
      if (isConnected) cleanup();
    });

    const onClose = callback => {
      if (isConnected) closeCallbacks.push(callback);
      else callback();
    };

    const context = {
      raw: res,
      log,
      get isConnected() {
        return isConnected;
      },
      safeWrite,
      cleanup,
      onClose
    };
    return context;
  };

  /**
   * Stream periodic data snapshots to the client.
   *
   * @param {object} reply - Fastify reply
   * @param {object} config
   * @param {string} config.name - cache key namespace
   * @param {object} [config.params] - params passed to fetchData (part of cache key)
   * @param {function} config.fetchData - async (params) => data
   * @param {number} [config.interval=5] - push interval in seconds
   * @param {number} [config.heartbeatInterval=30000] - heartbeat interval in ms
   * @param {number} [config.maxDuration=1800000] - max connection duration in ms
   * @returns {Promise<{isConnected: Function, close: Function, onClose: Function}>}
   */
  const send = async (reply, { name, params, fetchData, interval = 5, heartbeatInterval = DEFAULT_HEARTBEAT_INTERVAL, maxDuration = DEFAULT_MAX_DURATION } = {}) => {
    if (typeof fetchData !== 'function') {
      throw new TypeError('sse.send requires a fetchData function');
    }
    const intervalSeconds = assertPositive(interval, 'interval');
    const durationMs = assertPositive(maxDuration, 'maxDuration');
    const pushIntervalMs = intervalSeconds * 1000;
    const ctx = beginStream(reply, { heartbeatInterval });
    let pushTimer = null;
    let timeoutTimer = null;
    let pushing = false;

    // Client disconnect goes through beginStream's internal cleanup, not the
    // wrapped ctx.cleanup below — register timer clearing as a close callback
    // so timers are released regardless of which path closes the stream.
    ctx.onClose(() => {
      if (pushTimer) {
        clearTimeout(pushTimer);
        pushTimer = null;
      }
      if (timeoutTimer) {
        clearTimeout(timeoutTimer);
        timeoutTimer = null;
      }
    });

    const doPush = async () => {
      if (!ctx.isConnected || ctx.raw.writableEnded || pushing) return;
      pushing = true;
      try {
        try {
          const data = await getOrFetchData(name, params, fetchData, intervalSeconds);
          if (!ctx.isConnected || ctx.raw.writableEnded) return;
          ctx.safeWrite(formatData(data));
        } catch (err) {
          if (!ctx.isConnected || ctx.raw.writableEnded) return;
          ctx.log.error?.({ err }, 'SSE fetchData error');
          ctx.safeWrite(formatEvent('error', { message: err.message }));
        }
      } finally {
        pushing = false;
      }
      if (ctx.isConnected) {
        pushTimer = setTimeout(doPush, pushIntervalMs);
        if (pushTimer.unref) pushTimer.unref();
      }
    };

    const baseCleanup = ctx.cleanup;
    ctx.cleanup = () => {
      if (pushTimer) {
        clearTimeout(pushTimer);
        pushTimer = null;
      }
      if (timeoutTimer) {
        clearTimeout(timeoutTimer);
        timeoutTimer = null;
      }
      baseCleanup();
    };
    // Enforce maxDuration independently of fetchData latency.
    timeoutTimer = setTimeout(() => {
      if (!ctx.isConnected) return;
      ctx.safeWrite(formatEvent('timeout', { message: '连接已超时，自动断开' }));
      ctx.cleanup();
    }, durationMs);
    if (timeoutTimer.unref) timeoutTimer.unref();

    await doPush();
    return {
      isConnected: () => ctx.isConnected,
      close: () => ctx.cleanup(),
      onClose: ctx.onClose
    };
  };

  /**
   * Run a long-running task with SSE progress events.
   *
   * @param {object} reply - Fastify reply
   * @param {object} config
   * @param {string} config.name - task name for logging
   * @param {function} config.task - async ({ emit }) => result
   * @param {number} [config.heartbeatInterval=15000]
   * @param {number} [config.maxDuration=1800000]
   * @returns {Promise<object>} SSE context
   */
  const runTask = async (reply, { name, task, heartbeatInterval = 15000, maxDuration = DEFAULT_MAX_DURATION } = {}) => {
    if (typeof task !== 'function') {
      throw new TypeError('sse.runTask requires a task function');
    }
    const durationMs = assertPositive(maxDuration, 'maxDuration');
    const ctx = beginStream(reply, { heartbeatInterval });
    const emit = (event, data) => {
      if (!ctx.isConnected || ctx.raw.writableEnded) return;
      ctx.safeWrite(formatEvent(event, data));
    };
    const controller = new AbortController();
    let timeoutTimer = null;
    ctx.onClose(() => {
      if (timeoutTimer) {
        clearTimeout(timeoutTimer);
        timeoutTimer = null;
      }
    });

    timeoutTimer = setTimeout(() => {
      if (!ctx.isConnected) return;
      controller.abort();
      emit('error', { message: '连接已超时，自动断开', statusCode: 408 });
      ctx.cleanup();
    }, durationMs);
    if (timeoutTimer.unref) timeoutTimer.unref();

    try {
      const result = await task({ emit, signal: controller.signal });
      if (ctx.isConnected) emit('done', { success: true, ...(result || {}) });
    } catch (err) {
      ctx.log.error?.({ err, name }, 'SSE task error');
      if (ctx.isConnected) {
        emit('error', { message: err.message, statusCode: err.statusCode || 500 });
      }
    } finally {
      clearTimeout(timeoutTimer);
      ctx.cleanup();
    }

    return {
      isConnected: () => ctx.isConnected,
      close: () => ctx.cleanup(),
      onClose: ctx.onClose
    };
  };

  return { send, runTask };
}

module.exports = { createSse, SSE_HEADERS, DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_MAX_DURATION };
