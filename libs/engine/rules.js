const { fail, codes } = require('./errors');

const OPS = new Set(['rate', 'total', 'current', 'quantile', 'sum', 'div', 'mul', 'clamp']);

function assertExpr(expr, path = 'expr') {
  if (!expr || typeof expr !== 'object' || Array.isArray(expr)) {
    fail(codes.E_UNREGISTERED_METRIC, `invalid rule at ${path}`);
  }
  if (!OPS.has(expr.op)) {
    fail(codes.E_KIND_MISMATCH, `unsupported rule op: ${expr.op}`);
  }
  if (expr.args) {
    expr.args.forEach((a, i) => {
      if (a && a.op) assertExpr(a, `${path}.args[${i}]`);
    });
  }
}

function loadRules(ruleList, registry) {
  for (const item of ruleList || []) {
    assertExpr(item.expr);
    registry.registerRule(item.record, item.expr);
  }
  registry.validateDerives();
}

async function evalExpr(expr, ctx) {
  switch (expr.op) {
    case 'rate':
      return ctx.query.rate({
        metric: expr.metric,
        window: expr.window,
        labels: expr.labels,
        groupBy: expr.groupBy
      });
    case 'total':
      return ctx.query.total({
        metric: expr.metric,
        from: expr.from ?? ctx.from,
        to: expr.to ?? ctx.to,
        labels: expr.labels,
        groupBy: expr.groupBy,
        timezone: expr.timezone
      });
    case 'current':
      return ctx.query.current({
        metric: expr.metric,
        labels: expr.labels,
        at: expr.at || 'now'
      });
    case 'quantile':
      return ctx.query.quantile({
        metric: expr.metric,
        q: expr.q,
        window: expr.window,
        labels: expr.labels
      });
    case 'sum': {
      const parts = await Promise.all((expr.args || []).map(a => evalExpr(a, ctx)));
      if (parts.some(p => isMapData(p?.data))) {
        const data = combineMaps(parts, vals => vals.reduce((a, b) => a + b, 0));
        return mergeMeta(parts, data);
      }
      const data = parts.reduce((acc, p) => acc + numericParts(p).reduce((s, v) => s + v, 0), 0);
      return mergeMeta(parts, data);
    }
    case 'div': {
      const [a, b] = await Promise.all((expr.args || []).map(x => evalExpr(x, ctx)));
      if (isMapData(a?.data) || isMapData(b?.data)) {
        const data = {};
        for (const key of mapKeys([a, b])) {
          const num = pickScalar(a?.data, key);
          const den = pickScalar(b?.data, key);
          data[key] = den === 0 ? null : num / den;
        }
        return mergeMeta([a, b], data);
      }
      const num = numericParts(a).reduce((s, v) => s + v, 0);
      const den = numericParts(b).reduce((s, v) => s + v, 0);
      const data = den === 0 ? null : num / den;
      return mergeMeta([a, b], data);
    }
    case 'mul': {
      const parts = await Promise.all((expr.args || []).map(a => evalExpr(a, ctx)));
      if (parts.some(p => isMapData(p?.data))) {
        const data = combineMaps(parts, vals => vals.reduce((acc, v) => acc * v, 1));
        return mergeMeta(parts, data);
      }
      const data = parts.reduce((acc, p) => acc * (typeof p?.data === 'number' ? p.data : 0), 1);
      return mergeMeta(parts, data);
    }
    case 'clamp': {
      const [inner] = await Promise.all((expr.args || []).map(a => evalExpr(a, ctx)));
      const clampValue = v => {
        if (expr.min != null) v = Math.max(expr.min, v);
        if (expr.max != null) v = Math.min(expr.max, v);
        return v;
      };
      let data = inner.data;
      if (typeof data === 'number') {
        data = clampValue(data);
      } else if (isMapData(data)) {
        data = {};
        for (const [key, value] of Object.entries(inner.data)) {
          data[key] = typeof value === 'number' ? clampValue(value) : value;
        }
      }
      return { ...inner, data };
    }
    default:
      fail(codes.E_KIND_MISMATCH, `unsupported op ${expr.op}`);
  }
}

function numericParts(part) {
  if (!part) return [];
  if (typeof part.data === 'number') return [part.data];
  if (Array.isArray(part.values)) {
    return part.values.map(v => Number(v.value)).filter(Number.isFinite);
  }
  return [];
}

function isMapData(data) {
  return data != null && typeof data === 'object' && !Array.isArray(data);
}

function mapKeys(parts) {
  const keys = new Set();
  for (const p of parts) {
    if (isMapData(p?.data)) {
      for (const key of Object.keys(p.data)) keys.add(key);
    }
  }
  return [...keys];
}

function pickScalar(data, key) {
  const raw = isMapData(data) ? data[key] : data;
  const n = Number(raw);
  return Number.isFinite(n) ? n : 0;
}

function combineMaps(parts, reduceFn) {
  const out = {};
  for (const key of mapKeys(parts)) {
    out[key] = reduceFn(parts.map(p => pickScalar(p?.data, key)));
  }
  return out;
}

function mergeMeta(parts, data) {
  const incompleteWindows = [];
  let completeness = 'complete';
  let asOf = null;
  let stale = false;
  let level = null;
  let window = null;
  let snapshotAt = null;
  for (const p of parts) {
    if (!p) continue;
    if (p.snapshotAt && !snapshotAt) snapshotAt = p.snapshotAt;
    if (p.completeness === 'unrecoverable') completeness = 'unrecoverable';
    else if (p.completeness === 'incomplete' && completeness === 'complete') completeness = 'incomplete';
    if (p.incompleteWindows) incompleteWindows.push(...p.incompleteWindows);
    if (p.stale) stale = true;
    if (p.asOf && (!asOf || p.asOf < asOf)) asOf = p.asOf;
    level = level || p.level;
    window = window || p.window;
  }
  return { data, window, level, stale, completeness, incompleteWindows, asOf, snapshotAt };
}

module.exports = { loadRules, evalExpr, assertExpr, OPS };
