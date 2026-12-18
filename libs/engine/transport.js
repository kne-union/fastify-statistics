/**
 * Sidecar / service-mode HTTP ingest (P4).
 * Embed mode usually uses in-process record(); enable via enableHttpIngest / serviceMode.
 */
function createHttpIngest(engine, { prefix = '/ingest' } = {}) {
  return function registerRoutes(fastify, opts = {}) {
    const auth = opts.onRequest || [];
    fastify.post(`${prefix}/record`, { onRequest: auth }, async request => {
      const { seriesKey, seriesId, value, ts } = request.body || {};
      if (seriesId != null) {
        engine.record(seriesId, value ?? 1, ts || Date.now());
        return { ok: true };
      }
      if (!seriesKey) {
        const err = new Error('seriesKey or seriesId required');
        err.statusCode = 400;
        throw err;
      }
      engine.recordByKey(seriesKey, value ?? 1, ts || Date.now());
      return { ok: true };
    });
    fastify.post(`${prefix}/observe`, { onRequest: auth }, async request => {
      const { seriesId, value, ts } = request.body || {};
      engine.observe(seriesId, value, ts || Date.now());
      return { ok: true };
    });
    fastify.post(`${prefix}/set`, { onRequest: auth }, async request => {
      const { seriesId, value, ts } = request.body || {};
      engine.set(seriesId, value, ts || Date.now());
      return { ok: true };
    });
    fastify.get(`${prefix}/health`, async () => ({
      readiness: engine.readiness,
      degraded: engine.degraded,
      s5Armed: !!engine.s5Armed,
      threadingModel: engine.threadingModel || 'main'
    }));
  };
}

module.exports = { createHttpIngest };
