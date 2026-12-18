const crypto = require('node:crypto');

/**
 * Consistency hash ring for P4 shard ownership.
 * v2.0 may run with a single node; still usable.
 */
class Coordinator {
  constructor(options = {}) {
    this.virtualNodes = options.virtualNodes ?? 128;
    this.nodes = new Map(); // nodeId -> Set(vnode hash)
    this.ring = []; // [{hash, nodeId}]
  }

  _hash(value) {
    return crypto.createHash('sha1').update(String(value)).digest().readUInt32BE(0);
  }

  addNode(nodeId) {
    if (this.nodes.has(nodeId)) return;
    const vnodes = new Set();
    for (let i = 0; i < this.virtualNodes; i++) {
      vnodes.add(this._hash(`${nodeId}#${i}`));
    }
    this.nodes.set(nodeId, vnodes);
    this._rebuild();
  }

  removeNode(nodeId) {
    this.nodes.delete(nodeId);
    this._rebuild();
  }

  _rebuild() {
    const ring = [];
    for (const [nodeId, vnodes] of this.nodes.entries()) {
      for (const h of vnodes) ring.push({ hash: h, nodeId });
    }
    ring.sort((a, b) => a.hash - b.hash);
    this.ring = ring;
  }

  owner(seriesKey) {
    if (!this.ring.length) return null;
    const h = this._hash(seriesKey);
    for (const item of this.ring) {
      if (item.hash >= h) return item.nodeId;
    }
    return this.ring[0].nodeId;
  }

  isOwner(nodeId, seriesKey) {
    return this.owner(seriesKey) === nodeId;
  }
}

module.exports = { Coordinator };
