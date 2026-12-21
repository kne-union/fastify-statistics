function normalizeLabels(labels = {}) {
  const entries = Object.entries(labels)
    .filter(([, v]) => v != null && v !== '')
    .map(([k, v]) => [String(k), String(v)])
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  return Object.fromEntries(entries);
}

function formatLabels(labels) {
  const normalized = normalizeLabels(labels);
  return Object.entries(normalized)
    .map(([k, v]) => `${k}=${v}`)
    .join('|');
}

function buildSeriesKey(name, labels) {
  const body = formatLabels(labels);
  return body ? `${name}|${body}` : String(name);
}

function parseDurationMs(value, fallback = 0) {
  if (value == null) return fallback;
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  const s = String(value).trim();
  const m = /^(\d+)(ms|s|m|h|d)$/.exec(s);
  if (!m) return fallback;
  const n = Number(m[1]);
  const unit = m[2];
  if (unit === 'ms') return n;
  if (unit === 's') return n * 1000;
  if (unit === 'm') return n * 60 * 1000;
  if (unit === 'h') return n * 60 * 60 * 1000;
  if (unit === 'd') return n * 24 * 60 * 60 * 1000;
  return fallback;
}

const LEVEL_MS = {
  '1m': 60 * 1000,
  '5m': 5 * 60 * 1000,
  '1h': 60 * 60 * 1000,
  '1d': 24 * 60 * 60 * 1000,
  '1w': 7 * 24 * 60 * 60 * 1000,
  '1mo': 30 * 24 * 60 * 60 * 1000
};

// 全部聚合级别，按粒度从细到粗。从 LEVEL_MS 派生，避免多处硬编码列表漂移。
const LEVELS = Object.keys(LEVEL_MS);

function truncateWindowStart(ts, level) {
  const ms = LEVEL_MS[level];
  if (!ms) throw new Error(`Unknown level: ${level}`);
  if (level === '1mo') {
    const d = new Date(ts);
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1);
  }
  if (level === '1w') {
    const d = new Date(ts);
    const day = d.getUTCDay();
    const diff = (day + 6) % 7; // Monday start
    const monday = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() - diff);
    return monday;
  }
  if (level === '1d') {
    const d = new Date(ts);
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
  }
  return Math.floor(ts / ms) * ms;
}

function nextWindowStart(windowStart, level) {
  const ms = LEVEL_MS[level];
  if (level === '1mo') {
    const d = new Date(windowStart);
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1);
  }
  return windowStart + ms;
}

function pickLevelForRange(from, to) {
  const span = to - from;
  if (span <= 2 * LEVEL_MS['1h']) return '1m';
  if (span <= LEVEL_MS['1d']) return '5m';
  if (span <= 7 * LEVEL_MS['1d']) return '1h';
  if (span <= 90 * LEVEL_MS['1d']) return '1d';
  if (span <= 2 * 365 * LEVEL_MS['1d']) return '1w';
  return '1mo';
}

module.exports = {
  normalizeLabels,
  formatLabels,
  buildSeriesKey,
  parseDurationMs,
  LEVEL_MS,
  LEVELS,
  truncateWindowStart,
  nextWindowStart,
  pickLevelForRange
};
