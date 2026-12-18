const { expect } = require('chai');
const http = require('node:http');
const fastify = require('fastify');
const { formatData, formatEvent } = require('../libs/common/sse-format');
const { createSse } = require('../libs/engine/sse');

const connectSSE = (url, { duration = 500 } = {}) =>
  new Promise((resolve, reject) => {
    const chunks = [];
    let headers = null;
    const req = http.get(url, { headers: { Accept: 'text/event-stream' } }, res => {
      headers = res.headers;
      res.setEncoding('utf8');
      res.on('data', chunk => chunks.push(chunk));
    });
    req.on('error', reject);
    setTimeout(() => {
      req.destroy();
      resolve({ headers, body: chunks.join('') });
    }, duration);
  });

const parseEvents = body => {
  const events = [];
  for (const part of body.split('\n\n')) {
    if (!part.trim()) continue;
    const event = {};
    for (const line of part.split('\n')) {
      if (line.startsWith(': ')) event.comment = line.slice(2);
      else if (line.startsWith('event: ')) event.event = line.slice(7);
      else if (line.startsWith('data: ')) event.data = line.slice(6);
    }
    events.push(event);
  }
  return events;
};

const mountSse = async (options = {}) => {
  const app = fastify();
  const sse = createSse(options);
  return { app, sse };
};

describe('v2 SSE: formatData / formatEvent', () => {
  it('formats string / object / multiline data', () => {
    expect(formatData('hello')).to.equal('data: hello\n\n');
    expect(formatData({ value: 1 })).to.equal('data: {"value":1}\n\n');
    expect(formatData('a\nb')).to.equal('data: a\ndata: b\n\n');
  });

  it('formats named events', () => {
    expect(formatEvent('error', { message: 'fail' })).to.equal(
      'event: error\ndata: {"message":"fail"}\n\n'
    );
    expect(formatEvent('done', 'ok')).to.equal('event: done\ndata: ok\n\n');
  });
});

describe('v2 SSE: engine.sse.send', function () {
  this.timeout(15000);

  it('sends SSE headers immediately and pushes data', async () => {
    const { app, sse } = await mountSse();
    let n = 0;
    app.get('/sse', async (_req, reply) =>
      sse.send(reply, {
        name: 'test',
        params: {},
        fetchData: async () => ({ count: ++n }),
        interval: 0.1
      })
    );
    await app.listen({ port: 0 });
    const url = `http://127.0.0.1:${app.server.address().port}/sse`;
    const { headers, body } = await connectSSE(url, { duration: 450 });
    expect(headers['content-type']).to.equal('text/event-stream');
    expect(headers['cache-control']).to.equal('no-cache');
    expect(headers['connection']).to.equal('keep-alive');
    expect(headers['x-accel-buffering']).to.equal('no');
    const dataEvents = parseEvents(body).filter(e => e.data && !e.event);
    expect(dataEvents.length).to.be.at.least(2);
    expect(JSON.parse(dataEvents[0].data).count).to.equal(1);
    await app.close();
  });

  it('shares fetchData across clients within the same aligned window via cache', async () => {
    const store = {};
    const cache = {
      get: async key => store[key] ?? null,
      set: async (key, value) => {
        store[key] = value;
      }
    };
    const { app, sse } = await mountSse({ cache });
    let calls = 0;
    app.get('/sse', async (_req, reply) =>
      sse.send(reply, {
        name: 'cached',
        params: { a: 1 },
        fetchData: async () => ({ v: ++calls }),
        interval: 10
      })
    );
    await app.listen({ port: 0 });
    const url = `http://127.0.0.1:${app.server.address().port}/sse`;
    await connectSSE(url, { duration: 120 });
    await connectSSE(url, { duration: 120 });
    expect(calls).to.equal(1);
    expect(Object.keys(store).some(k => k.startsWith('statistics:sse:cached:'))).to.equal(true);
    await app.close();
  });

  it('emits an error event when fetchData throws, without dropping the stream', async () => {
    const { app, sse } = await mountSse();
    let n = 0;
    app.get('/sse', async (_req, reply) =>
      sse.send(reply, {
        name: 'err',
        params: {},
        fetchData: async () => {
          n += 1;
          if (n === 1) throw new Error('boom');
          return { ok: true };
        },
        interval: 0.1
      })
    );
    await app.listen({ port: 0 });
    const url = `http://127.0.0.1:${app.server.address().port}/sse`;
    const { body } = await connectSSE(url, { duration: 350 });
    const events = parseEvents(body);
    expect(events.some(e => e.event === 'error' && JSON.parse(e.data).message === 'boom')).to.equal(
      true
    );
    expect(events.some(e => e.data && !e.event)).to.equal(true);
    await app.close();
  });

  it('closes automatically at maxDuration with a timeout event', async () => {
    const { app, sse } = await mountSse();
    app.get('/sse', async (_req, reply) =>
      sse.send(reply, {
        name: 'timeout',
        params: {},
        fetchData: async () => ({ v: 1 }),
        interval: 0.05,
        maxDuration: 120
      })
    );
    await app.listen({ port: 0 });
    const url = `http://127.0.0.1:${app.server.address().port}/sse`;
    const { body } = await connectSSE(url, { duration: 300 });
    const events = parseEvents(body);
    expect(events.some(e => e.event === 'timeout')).to.equal(true);
    await app.close();
  });
});

describe('v2 SSE: engine.sse.runTask', function () {
  this.timeout(15000);

  it('emits progress events then done, and closes', async () => {
    const { app, sse } = await mountSse();
    app.get('/task', async (_req, reply) =>
      sse.runTask(reply, {
        name: 'job',
        task: async ({ emit }) => {
          emit('progress', { pct: 50 });
          return { id: 7 };
        }
      })
    );
    await app.listen({ port: 0 });
    const url = `http://127.0.0.1:${app.server.address().port}/task`;
    const { body } = await connectSSE(url, { duration: 250 });
    const events = parseEvents(body);
    expect(events.some(e => e.event === 'progress')).to.equal(true);
    const done = events.find(e => e.event === 'done');
    expect(done).to.exist;
    expect(JSON.parse(done.data).id).to.equal(7);
    await app.close();
  });

  it('emits an error event when task throws', async () => {
    const { app, sse } = await mountSse();
    app.get('/task', async (_req, reply) =>
      sse.runTask(reply, {
        name: 'job',
        task: async () => {
          throw new Error('task failed');
        }
      })
    );
    await app.listen({ port: 0 });
    const url = `http://127.0.0.1:${app.server.address().port}/task`;
    const { body } = await connectSSE(url, { duration: 200 });
    const events = parseEvents(body);
    expect(events.some(e => e.event === 'error' && JSON.parse(e.data).message === 'task failed')).to.equal(
      true
    );
    await app.close();
  });
});
