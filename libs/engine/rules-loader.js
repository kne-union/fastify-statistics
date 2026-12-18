const fs = require('node:fs');
const path = require('node:path');
const { fail, codes } = require('./errors');

/**
 * Load declarative rules from rulesPath (file or directory).
 * Supports .json always; .yaml/.yml via optional `yaml` package or JSON-compatible content.
 */
function loadRulesFromPath(rulesPath) {
  if (!rulesPath) return [];
  const abs = path.resolve(rulesPath);
  if (!fs.existsSync(abs)) {
    fail(codes.E_UNREGISTERED_METRIC, `rulesPath not found: ${abs}`);
  }
  const stat = fs.statSync(abs);
  if (stat.isDirectory()) {
    const files = fs
      .readdirSync(abs)
      .filter(f => /\.(json|ya?ml)$/i.test(f))
      .sort();
    const all = [];
    for (const f of files) {
      all.push(...parseRulesFile(path.join(abs, f)));
    }
    return all;
  }
  return parseRulesFile(abs);
}

function parseRulesFile(filePath) {
  const text = fs.readFileSync(filePath, 'utf8');
  const ext = path.extname(filePath).toLowerCase();
  if (ext === '.json') {
    const data = JSON.parse(text);
    return normalizeRuleList(data);
  }
  if (ext === '.yaml' || ext === '.yml') {
    return normalizeRuleList(parseYamlOrJson(text, filePath));
  }
  fail(codes.E_KIND_MISMATCH, `unsupported rules file: ${filePath}`);
}

function parseYamlOrJson(text, filePath) {
  const trimmed = text.trim();
  if (trimmed.startsWith('[') || trimmed.startsWith('{')) {
    return JSON.parse(trimmed);
  }
  try {
    // Optional peer: npm i yaml — used when rules are YAML
    // eslint-disable-next-line import/no-extraneous-dependencies
    const yaml = require('yaml');
    return yaml.parse(trimmed);
  } catch (err) {
    if (err.code === 'MODULE_NOT_FOUND') {
      fail(codes.E_UNREGISTERED_METRIC, `YAML rules require the "yaml" package, or use .json at ${filePath}`);
    }
    throw err;
  }
}

function normalizeRuleList(data) {
  if (Array.isArray(data)) return data;
  if (data && Array.isArray(data.rules)) return data.rules;
  fail(codes.E_UNREGISTERED_METRIC, 'rules file must be an array or { rules: [] }');
}

module.exports = { loadRulesFromPath, parseRulesFile };
