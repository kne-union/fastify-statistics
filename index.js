const fp = require('fastify-plugin');
const os = require('node:os');
const path = require('node:path');
const { createEngine } = require('./libs/engine/create-engine');
const { createHttpIngest } = require('./libs/engine/transport');

module.exports = fp(
  async (fastify, options) => {
    options = Object.assign(
      {},
      {
        prefix: '/api/statistics',
        dbTableNamePrefix: 't_',
        name: 'statistics',
        walDir: path.join(process.cwd(), 'data', 'statistics-wal'),
        threadingModel: 'main',
        instanceId: `${os.hostname()}:${process.pid}`,
        flushIntervalMs: 5000,
        compensationEnabled: true,
        defaultCardinalityLimit: 2000,
        autoRegister: false,
        rules: [],
        rulesPath: null,
        multiTenant: false,
        maxSeriesPerNamespace: 5000,
        maxMetricsPerNamespace: 200,
        enableHttpIngest: false,
        serviceMode: false,
        cache: null,
        sse: {
          enabled: false,
          interval: 5,
          heartbeatInterval: 30000,
          maxDuration: 1800000
        },
        getAuthenticate: () => [
          () => {
            throw new Error('接口禁止访问');
          }
        ]
      },
      options
    );

    const models = await fastify.sequelize.addModels(path.resolve(__dirname, './libs/models'), {
      prefix: options.dbTableNamePrefix,
      modelPrefix: options.name
    });

    // Ensure tables exist (v2 physical schema). Prefer create-only sync;
    // alter on SQLite can break composite unique indexes across restarts.
    const syncOpts = options.syncOptions || { alter: false };
    if (typeof fastify.sequelize.sync === 'function') {
      await fastify.sequelize.sync(syncOpts);
    } else {
      await fastify.sequelize.instance.sync(syncOpts);
    }

    const engine = createEngine({
      ...options,
      models,
      Op: fastify.sequelize.Sequelize.Op,
      log: fastify.log,
      runS4: options.compensationEnabled !== false
    });

    // Facade: plan uses flat fastify.statistics.*
    fastify.decorate(options.name, engine);

    // HTTP API
    const auth = options.getAuthenticate();

    fastify.get(`${options.prefix}/describe`, { onRequest: auth }, async () => engine.describe());

    fastify.get(`${options.prefix}/metrics`, { onRequest: auth }, async (request, reply) => {
      reply.type('text/plain; version=0.0.4');
      return engine.renderMetrics();
    });

    fastify.get(`${options.prefix}/health`, async () => engine.getHealth());

    fastify.post(`${options.prefix}/query/rate`, { onRequest: auth }, async request => engine.query.rate(request.body || {}));
    fastify.post(`${options.prefix}/query/total`, { onRequest: auth }, async request => engine.query.total(request.body || {}));
    fastify.post(`${options.prefix}/query/current`, { onRequest: auth }, async request => engine.query.current(request.body || {}));
    fastify.post(`${options.prefix}/query/quantile`, { onRequest: auth }, async request => engine.query.quantile(request.body || {}));
    fastify.post(`${options.prefix}/query/derived`, { onRequest: auth }, async request => engine.query.derived(request.body || {}));
    fastify.post(`${options.prefix}/query/batch`, { onRequest: auth }, async request => {
      const { requests } = request.body || {};
      return engine.query.batch(requests);
    });
    fastify.post(`${options.prefix}/query/buckets`, { onRequest: auth }, async request => engine.query.buckets(request.body || {}));

    // Optional built-in SSE route. Push capability lives in the package;
    // the fetchData default is produced by the query facade (same口径).
    if (options.sse && options.sse.enabled) {
      const sseCfg = options.sse;
      fastify.get(`${options.prefix}/sse`, { onRequest: auth }, async (request, reply) => {
        const { interval, heartbeatInterval, maxDuration, name = 'statistics.sse' } = sseCfg;
        const query = request.query || {};
        const metricList = query.metrics ? String(query.metrics).split(',') : [];
        const params = {
          from: query.from,
          to: query.to,
          metrics: metricList,
          namespace: query.namespace || null,
          timezone: query.timezone
        };
        const fetchData =
          typeof sseCfg.fetchData === 'function'
            ? sseCfg.fetchData
            : async p => {
                const now = Date.now();
                const from = p.from || new Date(now - 3600000).toISOString();
                const to = p.to || new Date(now).toISOString();
                const results = {};
                const list = p.metrics || [];
                if (list.length) {
                  const batchResults = await engine.query.batch(
                    list.map(metric => ({
                      type: 'total',
                      metric,
                      from,
                      to,
                      labels: p.namespace ? { namespace: p.namespace } : undefined,
                      timezone: p.timezone
                    }))
                  );
                  list.forEach((metric, index) => {
                    results[metric] = batchResults[index];
                  });
                }
                return {
                  readiness: engine.readiness,
                  degraded: engine.degraded,
                  date: new Date().toISOString().slice(0, 10),
                  data: results
                };
              };
        const requestedInterval = Number(query.interval);
        const pushInterval = Number.isFinite(requestedInterval) && requestedInterval > 0 ? Math.min(requestedInterval, 300) : interval;
        return engine.sse.send(reply, {
          name,
          params,
          fetchData,
          interval: pushInterval,
          heartbeatInterval,
          maxDuration
        });
      });
    }

    if (options.enableHttpIngest || options.serviceMode) {
      const ingestPrefix = options.ingestPrefix || `${options.prefix}/ingest`;
      createHttpIngest(engine, { prefix: ingestPrefix })(fastify, { onRequest: auth });
    }

    // Block ready only for S0–S3; S4/S5 scheduled inside start()
    fastify.addHook('onReady', async () => {
      try {
        await engine.start();
      } catch (err) {
        fastify.log.error({ err }, 'Statistics engine start failed');
        throw err;
      }
    });

    fastify.addHook('onClose', async () => {
      await engine.close();
    });
  },
  {
    name: 'fastify-statistics',
    dependencies: ['fastify-sequelize']
  }
);
