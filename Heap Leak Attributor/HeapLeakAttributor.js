#!/usr/bin/env node
'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const v8 = require('node:v8');
const zlib = require('node:zlib');

const READ_CHUNK_BYTES = 1 << 20;
const MAX_HEADER_BYTES = 1 << 20;
const MAX_STRING_BYTES = 1024;
const MAX_COUNT = 0x7ffffff0;
const DEFAULT_MIN_BYTES = 64 * 1024;
const DEFAULT_TOP = 10;

// A growth series counts as steady when its smallest step is at least
// STEADY_STEP_RATIO of the mean step, and as finished when its last step is below it.
const STEADY_STEP_RATIO = 0.2;
// A class level series must grow by this share of the surviving objects to matter.
const POPULATION_NOISE_RATIO = 0.1;
// Share of common object ids that may change constructor name before the
// snapshots are treated as coming from different processes.
const MAX_IDENTITY_MISMATCH = 0.01;
const MIN_COMMON_ID_RATIO = 0.3;

const HOLDER_SAMPLES = 8;
const HOLDER_SEARCH_LIMIT = 4000;
const DICTIONARY_KEY_COUNT = 32;
// This many same class objects dominating each other in a row is read as a linked list.
const CHAIN_LENGTH = 16;
const MAX_PATH_STEPS = 40;
const NONE = -1;

class SnapshotError extends Error {
  constructor(message) {
    super(message);
    this.name = 'SnapshotError';
  }
}

class ByteArena {
  constructor() {
    this.bytes = new Uint8Array(1 << 20);
    this.length = 0;
  }

  append(source, start, end) {
    const needed = this.length + (end - start);
    if (needed > this.bytes.length) {
      const grown = new Uint8Array(Math.max(needed, this.bytes.length * 2));
      grown.set(this.bytes.subarray(0, this.length));
      this.bytes = grown;
    }
    this.bytes.set(source.subarray(start, end), this.length);
    this.length = needed;
  }
}

const S_START = 0;
const S_KEY_OR_END = 1;
const S_KEY = 2;
const S_COLON = 3;
const S_VALUE = 4;
const S_AFTER = 5;
const S_CAPTURE = 6;
const S_SKIP = 7;
const S_INTS = 8;
const S_STRING_LIST = 9;
const S_STRING_BODY = 10;
const S_DONE = 11;

const isSpace = (c) => c === 32 || c === 10 || c === 13 || c === 9;

// Incremental parser for the .heapsnapshot JSON layout. It never builds the document
// as one JavaScript string, so the 512 MB string limit that breaks JSON.parse on
// large snapshots does not apply. Numbers go straight into typed arrays.
class SnapshotParser {
  constructor() {
    this.state = S_START;
    this.offset = 0;
    this.key = '';
    this.keyBytes = [];
    this.header = null;
    this.capture = null;
    this.depth = 0;
    this.inString = false;
    this.escaped = false;
    this.section = '';
    this.seen = new Set();
    this.value = 0;
    this.numberState = 0;
    this.field = 0;
    this.row = 0;
    this.listNeedsValue = false;
    this.arena = new ByteArena();
    this.stringStarts = null;
    this.stringHashes = null;
    this.stringCount = 0;
    this.stringKept = 0;
    this.stringHash = 0;
    this.locations = [];
  }

  fail(message) {
    throw new SnapshotError(`${message} (near byte ${this.offset})`);
  }

  push(chunk) {
    let i = 0;
    const n = chunk.length;
    while (i < n) {
      const c = chunk[i];
      switch (this.state) {
        case S_INTS:
          i = this.consumeInts(chunk, i);
          continue;
        case S_STRING_BODY:
          i = this.consumeStringBody(chunk, i);
          continue;
        case S_STRING_LIST:
          if (c === 34) {
            if (!this.listNeedsValue && this.stringCount > 0) this.fail('missing comma in the string table');
            this.beginString();
          } else if (c === 44) {
            if (this.listNeedsValue || this.stringCount === 0) this.fail('stray comma in the string table');
            this.listNeedsValue = true;
          } else if (c === 93) {
            if (this.listNeedsValue) this.fail('trailing comma in the string table');
            this.state = S_AFTER;
          } else if (!isSpace(c)) {
            this.fail('unexpected byte in the string table');
          }
          i++;
          continue;
        case S_CAPTURE:
        case S_SKIP:
          i = this.consumeNested(chunk, i);
          continue;
        default:
          break;
      }
      if (this.state === S_KEY && this.inString) {
        if (c === 34) {
          this.inString = false;
          this.key = Buffer.from(this.keyBytes).toString('utf8');
          this.state = S_COLON;
        } else {
          if (c === 92 || this.keyBytes.length > 64) this.fail('unexpected top level key');
          this.keyBytes.push(c);
        }
        i++;
        continue;
      }
      if (isSpace(c)) {
        i++;
        continue;
      }
      switch (this.state) {
        case S_START:
          if (c !== 123) this.fail('not a heap snapshot, expected a JSON object');
          this.state = S_KEY_OR_END;
          break;
        case S_KEY_OR_END:
        case S_KEY:
          if (c === 125 && this.state === S_KEY_OR_END) {
            this.state = S_DONE;
          } else if (c === 34) {
            this.state = S_KEY;
            this.inString = true;
            this.keyBytes = [];
          } else {
            this.fail('expected a top level key');
          }
          break;
        case S_COLON:
          if (c !== 58) this.fail('expected a colon');
          this.state = S_VALUE;
          break;
        case S_VALUE:
          this.beginValue(c);
          if (this.state === S_CAPTURE || this.state === S_SKIP) continue;
          break;
        case S_AFTER:
          if (c === 44) this.state = S_KEY;
          else if (c === 125) this.state = S_DONE;
          else this.fail(`unexpected byte after the "${this.section}" section`);
          break;
        case S_DONE:
          this.fail('unexpected data after the end of the snapshot');
          break;
        default:
          this.fail('internal parser state error');
      }
      i++;
    }
    this.offset += n;
  }

  beginValue(c) {
    this.section = this.key;
    if (this.seen.has(this.key)) this.fail(`duplicate "${this.key}" section`);
    this.seen.add(this.key);
    this.depth = 0;
    this.inString = false;
    this.escaped = false;
    if (this.key === 'snapshot') {
      if (c !== 123) this.fail('"snapshot" must be an object');
      this.capture = new ByteArena();
      this.state = S_CAPTURE;
      return;
    }
    if (this.key === 'nodes' || this.key === 'edges' || this.key === 'locations' || this.key === 'strings') {
      if (!this.header) this.fail(`"${this.key}" appears before the snapshot header`);
      if (c !== 91) this.fail(`"${this.key}" must be an array`);
      this.value = 0;
      this.numberState = 0;
      this.field = 0;
      this.row = 0;
      this.listNeedsValue = false;
      this.state = this.key === 'strings' ? S_STRING_LIST : S_INTS;
      if (this.key === 'strings') {
        this.stringStarts = new Float64Array(1 << 16);
        this.stringHashes = new Uint32Array(1 << 16);
      }
      return;
    }
    if (c !== 123 && c !== 91) this.fail(`unsupported value for "${this.key}"`);
    this.state = S_SKIP;
  }

  consumeNested(chunk, start) {
    let i = start;
    const n = chunk.length;
    while (i < n) {
      const c = chunk[i++];
      if (this.inString) {
        if (this.escaped) this.escaped = false;
        else if (c === 92) this.escaped = true;
        else if (c === 34) this.inString = false;
      } else if (c === 34) {
        this.inString = true;
      } else if (c === 123 || c === 91) {
        this.depth++;
      } else if (c === 125 || c === 93) {
        if (--this.depth === 0) {
          if (this.state === S_CAPTURE) {
            this.capture.append(chunk, start, i);
            this.readHeader();
          }
          this.state = S_AFTER;
          return i;
        }
      }
    }
    if (this.state === S_CAPTURE) {
      this.capture.append(chunk, start, n);
      if (this.capture.length > MAX_HEADER_BYTES) this.fail('snapshot header is too large');
    }
    return n;
  }

  readHeader() {
    let header;
    try {
      header = JSON.parse(Buffer.from(this.capture.bytes.buffer, 0, this.capture.length).toString('utf8'));
    } catch (error) {
      this.fail(`snapshot header is not valid JSON: ${error.message}`);
    }
    this.capture = null;
    const meta = header.meta;
    if (!meta || !Array.isArray(meta.node_fields) || !Array.isArray(meta.edge_fields)) {
      this.fail('snapshot header has no field description');
    }
    const nodeCount = header.node_count;
    const edgeCount = header.edge_count;
    for (const [label, count] of [['node_count', nodeCount], ['edge_count', edgeCount]]) {
      if (!Number.isInteger(count) || count < 0 || count > MAX_COUNT) this.fail(`bad ${label} in the header`);
    }
    if (nodeCount === 0) this.fail('snapshot holds no nodes');
    const role = (fields, names) => fields.map((field) => names.indexOf(field));
    const need = (fields, names) => {
      for (const name of names) if (!fields.includes(name)) this.fail(`snapshot format lacks the "${name}" field`);
    };
    need(meta.node_fields, ['type', 'name', 'id', 'self_size', 'edge_count']);
    need(meta.edge_fields, ['type', 'name_or_index', 'to_node']);
    if (!Array.isArray(meta.node_types?.[0]) || !Array.isArray(meta.edge_types?.[0])) {
      this.fail('snapshot header has no type names');
    }
    this.header = {
      nodeCount,
      edgeCount,
      nodeRoles: role(meta.node_fields, ['type', 'name', 'id', 'self_size', 'edge_count']),
      edgeRoles: role(meta.edge_fields, ['type', 'name_or_index', 'to_node']),
      locationRoles: role(meta.location_fields ?? [], ['object_index', 'script_id', 'line', 'column']),
      nodeTypes: meta.node_types[0],
      edgeTypes: meta.edge_types[0],
    };
    this.nodeType = new Uint8Array(nodeCount);
    this.nodeName = new Uint32Array(nodeCount);
    this.nodeId = new Float64Array(nodeCount);
    this.nodeSize = new Float64Array(nodeCount);
    this.firstEdge = new Uint32Array(nodeCount + 1);
    this.edgeType = new Uint8Array(edgeCount);
    this.edgeName = new Uint32Array(edgeCount);
    this.edgeTo = new Uint32Array(edgeCount);
  }

  consumeInts(chunk, start) {
    const n = chunk.length;
    const kind = this.section === 'nodes' ? 0 : this.section === 'edges' ? 1 : 2;
    let value = this.value;
    let numberState = this.numberState;
    let i = start;
    while (i < n) {
      const c = chunk[i++];
      if (c >= 48 && c <= 57) {
        if (numberState === 2) this.fail(`missing comma in "${this.section}"`);
        value = value * 10 + (c - 48);
        numberState = 1;
      } else if (c === 44) {
        if (numberState === 0) this.fail(`empty value in "${this.section}"`);
        this.emit(kind, value);
        value = 0;
        numberState = 0;
        this.listNeedsValue = true;
      } else if (c === 93) {
        if (numberState !== 0) this.emit(kind, value);
        else if (this.listNeedsValue) this.fail(`trailing comma in "${this.section}"`);
        this.endInts(kind);
        this.state = S_AFTER;
        return i;
      } else if (isSpace(c)) {
        if (numberState === 1) numberState = 2;
      } else {
        this.fail(`unexpected byte in "${this.section}"`);
      }
    }
    this.value = value;
    this.numberState = numberState;
    return n;
  }

  emit(kind, value) {
    const row = this.row;
    if (kind === 0) {
      const roles = this.header.nodeRoles;
      if (row >= this.header.nodeCount) this.fail('more nodes than the header declares');
      switch (roles[this.field]) {
        case 0: this.nodeType[row] = value; break;
        case 1: this.nodeName[row] = value; break;
        case 2: this.nodeId[row] = value; break;
        case 3: this.nodeSize[row] = value; break;
        case 4: this.firstEdge[row + 1] = this.firstEdge[row] + value; break;
        default: break;
      }
      if (++this.field === roles.length) {
        this.field = 0;
        this.row++;
      }
    } else if (kind === 1) {
      const roles = this.header.edgeRoles;
      if (row >= this.header.edgeCount) this.fail('more edges than the header declares');
      switch (roles[this.field]) {
        case 0: this.edgeType[row] = value; break;
        case 1: this.edgeName[row] = value; break;
        case 2: {
          const width = this.header.nodeRoles.length;
          const target = value / width;
          if (!Number.isInteger(target) || target >= this.header.nodeCount) this.fail('edge points outside the node table');
          this.edgeTo[row] = target;
          break;
        }
        default: break;
      }
      if (++this.field === roles.length) {
        this.field = 0;
        this.row++;
      }
    } else {
      this.locations.push(value);
    }
  }

  endInts(kind) {
    if (kind === 2) return;
    const expected = kind === 0 ? this.header.nodeCount : this.header.edgeCount;
    if (this.field !== 0 || this.row !== expected) {
      this.fail(`"${this.section}" holds ${this.row} rows but the header declares ${expected}`);
    }
  }

  beginString() {
    const index = this.stringCount;
    if (index + 1 >= this.stringStarts.length) {
      const starts = new Float64Array(this.stringStarts.length * 2);
      starts.set(this.stringStarts);
      this.stringStarts = starts;
      const hashes = new Uint32Array(this.stringHashes.length * 2);
      hashes.set(this.stringHashes);
      this.stringHashes = hashes;
    }
    this.stringStarts[index] = this.arena.length;
    this.stringKept = 0;
    this.stringHash = 0x811c9dc5;
    this.escaped = false;
    this.state = S_STRING_BODY;
  }

  consumeStringBody(chunk, start) {
    const n = chunk.length;
    let i = start;
    let hash = this.stringHash;
    let escaped = this.escaped;
    let closed = false;
    while (i < n) {
      const c = chunk[i];
      if (escaped) escaped = false;
      else if (c === 92) escaped = true;
      else if (c === 34) {
        closed = true;
        break;
      }
      hash = Math.imul(hash ^ c, 0x01000193);
      i++;
    }
    const keep = Math.min(i - start, MAX_STRING_BYTES - this.stringKept);
    if (keep > 0) {
      this.arena.append(chunk, start, start + keep);
      this.stringKept += keep;
    }
    this.stringHash = hash;
    this.escaped = escaped;
    if (!closed) return n;
    this.stringHashes[this.stringCount] = hash >>> 0;
    this.stringCount++;
    this.stringStarts[this.stringCount] = this.arena.length;
    this.listNeedsValue = false;
    this.state = S_STRING_LIST;
    return i + 1;
  }

  finish() {
    if (this.state !== S_DONE) {
      const where = this.section ? `inside or after the "${this.section}" section` : 'before any data';
      throw new SnapshotError(
        `snapshot is truncated ${where}, ${this.offset} bytes read. The process was probably killed while writing it`,
      );
    }
    for (const name of ['snapshot', 'nodes', 'edges', 'strings']) {
      if (!this.seen.has(name)) throw new SnapshotError(`snapshot has no "${name}" section`);
    }
    const { nodeCount, edgeCount, nodeTypes } = this.header;
    if (this.firstEdge[nodeCount] !== edgeCount) {
      throw new SnapshotError('node edge counts do not add up to the edge table');
    }
    for (let i = 0; i < nodeCount; i++) {
      if (this.nodeName[i] >= this.stringCount || this.nodeType[i] >= nodeTypes.length) {
        throw new SnapshotError(`node ${i} refers to a missing name or type`);
      }
    }
    return new HeapGraph(this);
  }
}

async function loadSnapshot(file) {
  const parser = new SnapshotParser();
  let handle;
  try {
    handle = await fs.promises.open(file, 'r');
  } catch (error) {
    throw new SnapshotError(`cannot open ${file}: ${error.message}`);
  }
  try {
    const magic = Buffer.alloc(2);
    const { bytesRead } = await handle.read(magic, 0, 2, 0);
    const gzipped = bytesRead === 2 && magic[0] === 0x1f && magic[1] === 0x8b;
    if (gzipped) {
      const raw = handle.createReadStream({ start: 0, highWaterMark: READ_CHUNK_BYTES, autoClose: false });
      const gunzip = zlib.createGunzip({ chunkSize: READ_CHUNK_BYTES });
      raw.on('error', (error) => gunzip.destroy(error));
      raw.pipe(gunzip);
      for await (const chunk of gunzip) parser.push(chunk);
    } else {
      const buffer = Buffer.allocUnsafe(READ_CHUNK_BYTES);
      let position = 0;
      for (;;) {
        const { bytesRead: got } = await handle.read(buffer, 0, buffer.length, position);
        if (got === 0) break;
        position += got;
        parser.push(buffer.subarray(0, got));
      }
    }
    return parser.finish();
  } catch (error) {
    if (error instanceof SnapshotError) throw new SnapshotError(`${file}: ${error.message}`);
    if (error?.code?.startsWith?.('Z_')) throw new SnapshotError(`${file}: gzip data is damaged or cut short`);
    throw error;
  } finally {
    await handle.close();
  }
}

const EPHEMERON_EDGE = /^\d+ \/ part of key \(.*? @\d+\) -> value \(.*? @\d+\) pair in WeakMap \(table @(\d+)\)$/;

class HeapGraph {
  constructor(parsed) {
    this.nodeCount = parsed.header.nodeCount;
    this.edgeCount = parsed.header.edgeCount;
    this.nodeTypes = parsed.header.nodeTypes;
    this.edgeTypes = parsed.header.edgeTypes;
    this.type = parsed.nodeType;
    this.name = parsed.nodeName;
    this.id = parsed.nodeId;
    this.selfSize = parsed.nodeSize;
    this.firstEdge = parsed.firstEdge;
    this.edgeType = parsed.edgeType;
    this.edgeName = parsed.edgeName;
    this.edgeTo = parsed.edgeTo;
    this.stringBytes = parsed.arena.bytes;
    this.stringStarts = parsed.stringStarts;
    this.stringHashes = parsed.stringHashes;
    this.stringCount = parsed.stringCount;
    this.stringCache = new Map();
    this.rawLocations = parsed.locations;
    this.locationRoles = parsed.header.locationRoles;
    this.nodeWidth = parsed.header.nodeRoles.length;

    const nodeTypeCode = (label) => this.nodeTypes.indexOf(label);
    const edgeTypeCode = (label) => this.edgeTypes.indexOf(label);
    this.T = {
      hidden: nodeTypeCode('hidden'),
      array: nodeTypeCode('array'),
      string: nodeTypeCode('string'),
      object: nodeTypeCode('object'),
      code: nodeTypeCode('code'),
      closure: nodeTypeCode('closure'),
      regexp: nodeTypeCode('regexp'),
      number: nodeTypeCode('number'),
      native: nodeTypeCode('native'),
      synthetic: nodeTypeCode('synthetic'),
      cons: nodeTypeCode('concatenated string'),
      sliced: nodeTypeCode('sliced string'),
      symbol: nodeTypeCode('symbol'),
      bigint: nodeTypeCode('bigint'),
      shape: nodeTypeCode('object shape'),
    };
    this.E = {
      context: edgeTypeCode('context'),
      element: edgeTypeCode('element'),
      property: edgeTypeCode('property'),
      internal: edgeTypeCode('internal'),
      hidden: edgeTypeCode('hidden'),
      shortcut: edgeTypeCode('shortcut'),
      weak: edgeTypeCode('weak'),
    };
    this.classIds = null;
    this.classNames = [];
  }

  text(index) {
    let value = this.stringCache.get(index);
    if (value !== undefined) return value;
    const start = this.stringStarts[index];
    let raw = Buffer.from(this.stringBytes.buffer, start, this.stringStarts[index + 1] - start).toString('utf8');
    for (let trim = 0; trim <= 6; trim++) {
      try {
        value = JSON.parse(`"${raw}"`);
        break;
      } catch {
        // The stored prefix may stop in the middle of an escape such as \u00e9.
        raw = raw.slice(0, -1);
      }
    }
    value ??= '(undecodable)';
    this.stringCache.set(index, value);
    return value;
  }

  nodeText(node) {
    return this.text(this.name[node]);
  }

  // V8 internals that only exist to serve another object: tables, descriptors, maps, code.
  isPlumbing(node) {
    const type = this.type[node];
    const T = this.T;
    return type === T.array || type === T.hidden || type === T.code || type === T.shape || this.isContext(node);
  }

  isContext(node) {
    return this.type[node] === this.T.object && /^system \/ Context(?: \/ |$)/.test(this.nodeText(node));
  }

  isGenericHolder(node) {
    if (node === 0 || this.type[node] === this.T.synthetic) return true;
    if (this.userRoots === undefined) {
      this.userRoots = new Set();
      for (let e = this.firstEdge[0]; e < this.firstEdge[1]; e++) {
        if (this.edgeType[e] === this.E.shortcut) this.userRoots.add(this.edgeTo[e]);
      }
    }
    const name = this.nodeText(node);
    return this.userRoots.has(node) || name === 'system / NativeContext' || name.startsWith('Node / ');
  }

  // Everything reachable from the global object belongs to the program. Debugger handles
  // and GC root categories also point into it and would hide the real owner, so an edge
  // from outside the program into it is not counted. Chrome DevTools applies the same rule.
  markProgramOwned() {
    const { nodeCount, firstEdge, edgeTo, edgeType, E } = this;
    const owned = new Uint8Array(nodeCount);
    const stack = new Uint32Array(nodeCount);
    let top = 0;
    const visit = (node) => {
      if (owned[node] === 0) {
        owned[node] = 1;
        stack[top++] = node;
      }
    };
    for (let e = firstEdge[0]; e < firstEdge[1]; e++) {
      if (edgeType[e] === E.shortcut || this.nodeText(edgeTo[e]) === '(Document DOM trees)') visit(edgeTo[e]);
    }
    while (top > 0) {
      const node = stack[--top];
      for (let e = firstEdge[node]; e < firstEdge[node + 1]; e++) if (edgeType[e] !== E.weak) visit(edgeTo[e]);
    }
    return owned;
  }

  // Marks edges that can keep their target alive. Weak edges never do, shortcuts only
  // matter at the root and a WeakMap value is charged to its key, not to the table.
  markStrongEdges() {
    const ephemeronTable = new Map();
    const bytes = this.stringBytes;
    for (let s = 0; s < this.stringCount; s++) {
      const start = this.stringStarts[s];
      const end = this.stringStarts[s + 1];
      if (end - start < 40 || bytes[start] < 48 || bytes[start] > 57 || bytes[end - 1] !== 41) continue;
      const match = EPHEMERON_EDGE.exec(this.text(s));
      if (match) ephemeronTable.set(s, Number(match[1]));
    }
    const owned = this.markProgramOwned();
    const strong = new Uint8Array(this.edgeCount);
    const { weak, shortcut, internal } = this.E;
    for (let node = 0; node < this.nodeCount; node++) {
      for (let e = this.firstEdge[node]; e < this.firstEdge[node + 1]; e++) {
        const type = this.edgeType[e];
        if (type === weak || this.edgeTo[e] === node) continue;
        if (node !== 0 && (type === shortcut || owned[this.edgeTo[e]] > owned[node])) continue;
        if (type === internal && ephemeronTable.size > 0 && ephemeronTable.get(this.edgeName[e]) === this.id[node]) continue;
        strong[e] = 1;
      }
    }
    this.strong = strong;
  }

  buildRetainers() {
    const { nodeCount, edgeCount, edgeTo, firstEdge, strong } = this;
    const first = new Uint32Array(nodeCount + 1);
    let total = 0;
    for (let e = 0; e < edgeCount; e++) {
      if (strong[e]) {
        first[edgeTo[e] + 1]++;
        total++;
      }
    }
    for (let i = 0; i < nodeCount; i++) first[i + 1] += first[i];
    const cursor = first.slice(0, nodeCount);
    const source = new Uint32Array(total);
    for (let node = 0; node < nodeCount; node++) {
      for (let e = firstEdge[node]; e < firstEdge[node + 1]; e++) {
        if (strong[e]) source[cursor[edgeTo[e]]++] = node;
      }
    }
    this.firstRetainer = first;
    this.retainerNode = source;
  }

  // Semi-NCA dominator construction. All working arrays are indexed by DFS number,
  // every walk is iterative and unreachable nodes keep idom NONE.
  computeDominators() {
    const { nodeCount, firstEdge, edgeTo, strong, firstRetainer, retainerNode } = this;
    const number = new Int32Array(nodeCount).fill(NONE);
    const vertex = new Uint32Array(nodeCount);
    const parent = new Int32Array(nodeCount);
    const cursor = new Uint32Array(nodeCount);
    const stack = new Uint32Array(nodeCount);
    let reached = 0;
    let top = 0;
    number[0] = reached;
    vertex[reached++] = 0;
    stack[top++] = 0;
    cursor[0] = firstEdge[0];
    while (top > 0) {
      const node = stack[top - 1];
      const end = firstEdge[node + 1];
      let e = cursor[node];
      let next = NONE;
      for (; e < end; e++) {
        if (strong[e] && number[edgeTo[e]] === NONE) {
          next = edgeTo[e++];
          break;
        }
      }
      cursor[node] = e;
      if (next === NONE) {
        top--;
        continue;
      }
      number[next] = reached;
      parent[reached] = number[node];
      vertex[reached++] = next;
      cursor[next] = firstEdge[next];
      stack[top++] = next;
    }

    const idom = parent.slice(0, reached);
    const ancestor = parent.slice(0, reached);
    const semi = new Int32Array(reached);
    const label = new Int32Array(reached);
    for (let i = 0; i < reached; i++) {
      semi[i] = i;
      label[i] = i;
    }
    const evaluate = (start, lastLinked) => {
      if (ancestor[start] < lastLinked) return label[start];
      let depth = 0;
      let v = start;
      do {
        stack[depth++] = v;
        v = ancestor[v];
      } while (ancestor[v] >= lastLinked);
      let above = v;
      let bestLabel = label[v];
      do {
        v = stack[--depth];
        ancestor[v] = ancestor[above];
        if (semi[bestLabel] < semi[label[v]]) label[v] = bestLabel;
        else bestLabel = label[v];
        above = v;
      } while (depth > 0);
      return label[start];
    };
    for (let i = reached - 1; i > 0; i--) {
      let best = parent[i];
      const node = vertex[i];
      for (let r = firstRetainer[node]; r < firstRetainer[node + 1]; r++) {
        const from = number[retainerNode[r]];
        if (from === NONE) continue;
        const candidate = semi[evaluate(from, i + 1)];
        if (candidate < best) best = candidate;
      }
      semi[i] = best;
    }
    for (let i = 1; i < reached; i++) {
      let candidate = idom[i];
      while (candidate > semi[i]) candidate = idom[candidate];
      idom[i] = candidate;
    }

    this.order = vertex.subarray(0, reached);
    this.idom = new Int32Array(nodeCount).fill(NONE);
    this.retained = Float64Array.from(this.selfSize);
    for (let i = 1; i < reached; i++) this.idom[vertex[i]] = vertex[idom[i]];
    for (let i = reached - 1; i > 0; i--) this.retained[this.idom[vertex[i]]] += this.retained[vertex[i]];
    this.reached = reached;
  }

  analyze() {
    this.markStrongEdges();
    this.buildRetainers();
    this.computeDominators();
    return this;
  }

  className(node) {
    const T = this.T;
    const type = this.type[node];
    switch (type) {
      case T.string:
      case T.cons:
      case T.sliced: return '(string)';
      case T.array: return '(array)';
      case T.code: return '(compiled code)';
      case T.shape: return '(object shape)';
      case T.symbol: return '(symbol)';
      case T.bigint: return '(bigint)';
      case T.number: return '(number)';
      case T.regexp: return '(regexp)';
      case T.closure: return `${this.nodeText(node) || '(anonymous)'}()`;
      default: {
        if (this.isContext(node)) return '(closure scope)';
        return this.nodeText(node).replace(/^system \/ /, '') || '(unnamed)';
      }
    }
  }

  internClasses() {
    if (this.classIds) return;
    const byKey = new Map();
    const byName = new Map();
    const ids = new Int32Array(this.nodeCount);
    for (let node = 0; node < this.nodeCount; node++) {
      const key = this.type[node] * 4294967296 + this.name[node];
      let id = byKey.get(key);
      if (id === undefined) {
        const label = this.className(node);
        id = byName.get(label);
        if (id === undefined) {
          id = this.classNames.length;
          this.classNames.push(label);
          byName.set(label, id);
        }
        byKey.set(key, id);
      }
      ids[node] = id;
    }
    this.classIds = ids;
  }

  outgoing(node, edgeType, nameText) {
    for (let e = this.firstEdge[node]; e < this.firstEdge[node + 1]; e++) {
      if (this.edgeType[e] === edgeType && this.text(this.edgeName[e]) === nameText) return this.edgeTo[e];
    }
    return NONE;
  }

  closureLocation(node) {
    if (!this.locationRow) {
      this.locationRow = new Map();
      const width = this.locationRoles.length;
      const object = this.locationRoles.indexOf(0);
      if (width > 0 && object !== NONE) {
        for (let at = 0; at + width <= this.rawLocations.length; at += width) {
          this.locationRow.set(this.rawLocations[at + object] / this.nodeWidth, at);
        }
      }
    }
    const at = this.locationRow.get(node);
    if (at === undefined) return '';
    const line = this.rawLocations[at + this.locationRoles.indexOf(2)] + 1;
    const column = this.rawLocations[at + this.locationRoles.indexOf(3)] + 1;
    const shared = this.outgoing(node, this.E.internal, 'shared');
    const script = shared === NONE ? NONE : this.outgoing(shared, this.E.internal, 'script');
    const file = script === NONE ? '' : this.nodeText(script).replace(/^file:\/\//, '');
    return `${file || '(unknown script)'}:${line}:${column}`;
  }
}

// Open addressing table from object id to node ordinal, kept per snapshot.
class IdTable {
  constructor(ids) {
    let capacity = 16;
    while (capacity < ids.length * 1.6) capacity *= 2;
    this.mask = capacity - 1;
    this.keys = new Float64Array(capacity).fill(NONE);
    this.ordinals = new Int32Array(capacity);
    this.maxId = 0;
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i];
      if (id > this.maxId) this.maxId = id;
      let slot = this.slotOf(id);
      while (this.keys[slot] !== NONE && this.keys[slot] !== id) slot = (slot + 1) & this.mask;
      if (this.keys[slot] === id) throw new SnapshotError(`object id ${id} appears twice in one snapshot`);
      this.keys[slot] = id;
      this.ordinals[slot] = i;
    }
  }

  slotOf(id) {
    const low = id >>> 0;
    const high = (id / 4294967296) >>> 0;
    let h = Math.imul(low ^ Math.imul(high, 0x9e3779b1), 0x85ebca6b);
    h ^= h >>> 15;
    return h & this.mask;
  }

  get(id) {
    let slot = this.slotOf(id);
    for (;;) {
      const key = this.keys[slot];
      if (key === id) return this.ordinals[slot];
      if (key === NONE) return NONE;
      slot = (slot + 1) & this.mask;
    }
  }
}

// What an earlier snapshot is reduced to once its graph has been analyzed.
function digestOf(graph, file) {
  graph.internClasses();
  const population = new Map();
  const counts = new Float64Array(graph.classNames.length);
  const identity = new Uint32Array(graph.nodeCount);
  let liveBytes = 0;
  for (let node = 0; node < graph.nodeCount; node++) {
    const type = graph.type[node];
    if (type === graph.T.object || type === graph.T.closure) {
      identity[node] = (Math.imul(graph.stringHashes[graph.name[node]], 31) + type) >>> 0 || 1;
    }
    if (node === 0 || graph.idom[node] !== NONE) {
      counts[graph.classIds[node]]++;
      liveBytes += graph.selfSize[node];
    }
  }
  for (let c = 0; c < counts.length; c++) population.set(graph.classNames[c], counts[c]);
  return {
    file,
    nodeCount: graph.nodeCount,
    liveBytes,
    table: new IdTable(graph.id),
    retained: graph.retained,
    identity,
    population,
  };
}

function retainedIn(digest, id) {
  const node = digest.table.get(id);
  return node === NONE ? 0 : digest.retained[node];
}

const V8_FILE_NAME = /^Heap\.\d{8}\.\d{6}\.(\d+)\.(\d+)\.\d+\.heapsnapshot(?:\.gz)?$/;

// Object ids only mean something inside one isolate. Comparing two pods, or the same
// pod across a restart, yields a report that looks plausible and is entirely wrong.
function assertSameProcess(earlier, later) {
  const nameA = V8_FILE_NAME.exec(path.basename(earlier.file));
  const nameB = V8_FILE_NAME.exec(path.basename(later.file));
  if (nameA && nameB && (nameA[1] !== nameB[1] || nameA[2] !== nameB[2])) {
    throw new SnapshotError(
      `${earlier.file} and ${later.file} come from different processes or threads, according to their file names`,
    );
  }
  if (later.table.maxId < earlier.table.maxId) {
    throw new SnapshotError(
      `${later.file} looks older than ${earlier.file}. Pass snapshots oldest first, all from one process`,
    );
  }
  let common = 0;
  let mismatched = 0;
  let candidates = 0;
  const { keys, ordinals } = earlier.table;
  for (let slot = 0; slot < keys.length; slot++) {
    if (keys[slot] === NONE) continue;
    const identity = earlier.identity[ordinals[slot]];
    if (identity === 0) continue;
    candidates++;
    const other = later.table.get(keys[slot]);
    if (other === NONE) continue;
    common++;
    if (later.identity[other] !== identity) mismatched++;
  }
  if (common < candidates * MIN_COMMON_ID_RATIO || mismatched > common * MAX_IDENTITY_MISMATCH) {
    throw new SnapshotError(
      `${earlier.file} and ${later.file} do not look like the same process: ` +
        `${common} of ${candidates} objects still present, ${mismatched} of those changed constructor. ` +
        'Use --force if you are sure',
    );
  }
}

function classifySeries(series, noiseFloor) {
  const steps = [];
  for (let i = 1; i < series.length; i++) steps.push(series[i] - series[i - 1]);
  const total = series[series.length - 1] - series[0];
  if (total < noiseFloor || total <= 0) return 'stable';
  if (steps.length === 1) return 'unconfirmed';
  const mean = total / steps.length;
  if (steps[steps.length - 1] < mean * STEADY_STEP_RATIO) return 'plateau';
  return Math.min(...steps) >= mean * STEADY_STEP_RATIO ? 'steady' : 'uneven';
}

const VERDICT_OF_TREND = {
  stable: 'churn',
  plateau: 'plateau',
  steady: 'leak',
  uneven: 'suspect',
  unconfirmed: 'suspect',
};

const VERDICT_RANK = { leak: 0, suspect: 1, plateau: 2, churn: 3 };

function attribute(graph, digests, options) {
  const intervals = digests.length - 1;
  const { order, idom, selfSize } = graph;
  const birth = new Uint8Array(graph.nodeCount);
  for (let node = 0; node < graph.nodeCount; node++) {
    let k = 0;
    while (k < intervals && digests[k].table.get(graph.id[node]) === NONE) k++;
    birth[node] = k;
  }

  const holder = new Int32Array(graph.nodeCount).fill(NONE);
  const head = new Int32Array(graph.nodeCount).fill(NONE);
  const chainDepth = new Int32Array(graph.nodeCount);
  const chainOwner = new Int32Array(graph.nodeCount).fill(NONE);
  // The tail of a linked list is where new items hang, but the list is what grows.
  const resolveChain = (node) => (chainDepth[node] >= CHAIN_LENGTH && chainOwner[node] !== NONE ? chainOwner[node] : node);
  const generic = new Map();
  const isGeneric = (node) => {
    let answer = generic.get(node);
    if (answer === undefined) generic.set(node, (answer = graph.isGenericHolder(node)));
    return answer;
  };
  const groups = new Map();
  const classIds = graph.classIds;
  let bornBytes = 0;

  // DFS order guarantees that a dominator is visited before everything it dominates.
  for (let i = 0; i < order.length; i++) {
    const node = order[i];
    const above = i === 0 ? NONE : idom[node];
    if (birth[node] === 0) {
      const scopeOrObject = !graph.isPlumbing(node) || graph.isContext(node);
      holder[node] = above === NONE || scopeOrObject ? node : holder[above];
      if (above !== NONE && holder[node] === node) {
        const outer = holder[above];
        const linked = birth[above] === 0 && classIds[outer] === classIds[node];
        chainDepth[node] = linked ? chainDepth[outer] + 1 : 0;
        chainOwner[node] = linked ? chainOwner[outer] : outer;
      }
      continue;
    }
    const owner = resolveChain(holder[above]);
    holder[node] = owner;
    const inherited = birth[above] > 0 ? head[above] : NONE;
    if (graph.isPlumbing(node)) head[node] = inherited;
    else head[node] = inherited !== NONE && classIds[inherited] !== classIds[node] ? inherited : node;

    const top = head[node];
    const label = classIds[top === NONE ? node : top];
    const key = isGeneric(owner) ? `${owner}:${label}` : String(owner);
    let group = groups.get(key);
    if (!group) {
      group = {
        owner,
        generic: isGeneric(owner),
        label,
        bytes: 0,
        objects: 0,
        births: new Array(intervals).fill(0),
        contents: new Map(),
        samples: [],
      };
      groups.set(key, group);
    }
    const bytes = selfSize[node];
    bornBytes += bytes;
    group.bytes += bytes;
    let content = group.contents.get(label);
    if (!content) group.contents.set(label, (content = { count: 0, bytes: 0, headless: top === NONE, example: top }));
    content.bytes += bytes;
    if (top === node) {
      content.count++;
      group.objects++;
      group.births[birth[node] - 1]++;
      if (group.samples.length < HOLDER_SAMPLES) {
        group.samples.push(node);
      } else {
        const weakest = group.samples.reduce((w, s, at) => (birth[s] > birth[group.samples[w]] ? at : w), 0);
        if (birth[node] < birth[group.samples[weakest]]) group.samples[weakest] = node;
      }
    }
  }

  const candidates = [...groups.values()].filter((group) => group.bytes >= options.minBytes);
  measureTrends(graph, digests, candidates);
  for (const group of candidates) {
    const floor = group.generic ? Math.max(1, group.objects * POPULATION_NOISE_RATIO) : options.minBytes;
    group.trend = classifySeries(group.series, floor);
    group.verdict = VERDICT_OF_TREND[group.trend];
    // Growth that kept nothing from the first interval is turnover inside a growing neighbour.
    if (group.objects > 0 && intervals > 1 && group.births[0] === 0 && group.verdict !== 'churn') {
      group.verdict = group.births[intervals - 1] === group.objects ? 'churn' : 'suspect';
    }
  }
  candidates.sort((a, b) => VERDICT_RANK[a.verdict] - VERDICT_RANK[b.verdict] || b.bytes - a.bytes);
  const ownerOf = (node) => resolveChain(graph.isPlumbing(node) && !graph.isContext(node) ? holder[node] : node);
  return { candidates, birth, ownerOf, bornBytes };
}

// For a real container the evidence is its own retained size in every snapshot, minus
// nested containers that are reported separately. For a root there is no such number,
// so the live count of that class is used instead.
function measureTrends(graph, digests, candidates) {
  const byOwner = new Map();
  for (const group of candidates) if (!group.generic) byOwner.set(group.owner, group);
  for (const group of candidates) {
    if (group.generic) {
      group.unit = 'objects';
      group.series = digests.map((digest) => digest.population.get(graph.classNames[group.label]) ?? 0);
    } else {
      group.unit = 'bytes';
      group.series = digests.map((digest) => retainedIn(digest, graph.id[group.owner]));
    }
  }
  const raw = new Map([...byOwner].map(([owner, group]) => [owner, group.series.slice()]));
  for (const owner of byOwner.keys()) {
    let above = graph.idom[owner];
    while (above !== NONE && !byOwner.has(above)) above = graph.idom[above];
    if (above === NONE) continue;
    const outer = byOwner.get(above).series;
    raw.get(owner).forEach((value, k) => {
      outer[k] = Math.max(0, outer[k] - value);
    });
  }
}

const ROOT_CATEGORY_COST = 40;
const PATH_BUCKETS = 128;

// Cheapest path from the root where cost means "hard to read": variables and
// properties are cheap, engine internals are expensive.
class PathFinder {
  constructor(graph) {
    this.graph = graph;
    const { nodeCount, firstEdge, edgeTo, edgeType, strong, type, E, T } = graph;
    const cost = new Int32Array(nodeCount).fill(0x7fffffff);
    this.viaNode = new Int32Array(nodeCount).fill(NONE);
    this.viaEdge = new Int32Array(nodeCount).fill(NONE);
    const buckets = Array.from({ length: PATH_BUCKETS }, () => []);
    cost[0] = 0;
    buckets[0].push(0);
    let pending = 1;
    for (let distance = 0; pending > 0; distance++) {
      const bucket = buckets[distance % PATH_BUCKETS];
      for (let at = 0; at < bucket.length; at++) {
        const node = bucket[at];
        pending--;
        if (cost[node] !== distance) continue;
        for (let e = firstEdge[node]; e < firstEdge[node + 1]; e++) {
          if (!strong[e]) continue;
          const to = edgeTo[e];
          const kind = edgeType[e];
          let step = kind === E.internal ? 2 : kind === E.hidden ? 4 : 1;
          if (node === 0 && kind !== E.shortcut) step += ROOT_CATEGORY_COST;
          if (type[to] === T.code) step += 6;
          else if (type[to] === T.shape) step += 12;
          if (kind === E.property) {
            const name = graph.text(graph.edgeName[e]);
            if (name === '__proto__' || name === 'constructor' || name === 'prototype') step += 3;
          }
          if (distance + step < cost[to]) {
            cost[to] = distance + step;
            this.viaNode[to] = node;
            this.viaEdge[to] = e;
            buckets[(distance + step) % PATH_BUCKETS].push(to);
            pending++;
          }
        }
      }
      bucket.length = 0;
    }
  }

  edgesTo(node) {
    const edges = [];
    for (let at = node; at !== 0 && this.viaNode[at] !== NONE; at = this.viaNode[at]) {
      edges.push({ from: this.viaNode[at], edge: this.viaEdge[at], to: at });
    }
    return edges.reverse();
  }
}

const SAFE_NAME = /^[\p{L}\p{N}_$<>#.:/ ()[\]-]+$/u;

// Property names can be data: a cache keyed by email or token puts it in the snapshot.
function safeName(name, showNames) {
  if (showNames) return name;
  const bare = name.replace(/^<symbol (.*)>$/s, '$1');
  const digits = (bare.match(/\d/g) ?? []).length;
  const opaque = (bare.length >= 16 && digits >= 4) || /^\d{5,}$/.test(bare);
  if (bare.length > 48 || opaque || !SAFE_NAME.test(bare)) return `<redacted, ${name.length} chars>`;
  return name;
}

class Narrator {
  constructor(graph, options) {
    this.graph = graph;
    this.showNames = options.showNames;
    graph.internClasses();
    this.paths = new PathFinder(graph);
    this.dictionaries = new Map();
  }

  isDictionary(node) {
    let answer = this.dictionaries.get(node);
    if (answer === undefined) {
      const { graph } = this;
      let keys = 0;
      for (let e = graph.firstEdge[node]; e < graph.firstEdge[node + 1]; e++) {
        if (graph.edgeType[e] === graph.E.property) keys++;
      }
      const type = graph.type[node];
      answer = keys > DICTIONARY_KEY_COUNT && type === graph.T.object && /^(Object|\{.*)$/s.test(graph.nodeText(node));
      this.dictionaries.set(node, answer);
    }
    return answer;
  }

  edgeLabel({ from, edge }) {
    const { graph } = this;
    const { E } = graph;
    const kind = graph.edgeType[edge];
    if (kind === E.element) return graph.type[from] === graph.T.synthetic ? '' : `[${graph.edgeName[edge]}]`;
    if (kind === E.context) return `variable ${safeName(graph.text(graph.edgeName[edge]), this.showNames)}`;
    if (kind === E.property) {
      if (this.isDictionary(from) && !this.showNames) return '[key]';
      return `.${safeName(graph.text(graph.edgeName[edge]), this.showNames)}`;
    }
    return '';
  }

  describe(node) {
    const { graph } = this;
    const { T } = graph;
    if (node === 0) return '(root)';
    if (graph.isContext(node)) {
      const names = [];
      for (let e = graph.firstEdge[node]; e < graph.firstEdge[node + 1]; e++) {
        if (graph.edgeType[e] === graph.E.context) names.push(safeName(graph.text(graph.edgeName[e]), this.showNames));
      }
      const shown = names.slice(0, 5).join(', ');
      return `closure scope {${shown}${names.length > 5 ? ', ...' : ''}}`;
    }
    if (graph.type[node] === T.closure) {
      const location = graph.closureLocation(node);
      return `${graph.className(node)}${location ? ` at ${location}` : ''}`;
    }
    if (graph.type[node] === T.object && graph.nodeText(node) === 'Object') return this.describeLiteral(node);
    const name = graph.className(node);
    return name.length > 80 ? `${name.slice(0, 77)}...` : name;
  }

  // "Object" says nothing, so object literals are shown with their first few keys.
  describeLiteral(node) {
    const { graph } = this;
    if (this.isDictionary(node)) return 'Object (dictionary)';
    const keys = [];
    for (let e = graph.firstEdge[node]; e < graph.firstEdge[node + 1]; e++) {
      if (graph.edgeType[e] !== graph.E.property) continue;
      const key = graph.text(graph.edgeName[e]);
      if (key !== '__proto__') keys.push(safeName(key, this.showNames));
    }
    if (keys.length === 0) return 'Object';
    return `Object {${keys.slice(0, 4).join(', ')}${keys.length > 4 ? ', ...' : ''}}`;
  }

  // A variable is easier to find with a file and line, so name a function that sees it.
  scopeText(node) {
    const { graph } = this;
    let scope = graph.isContext(node) ? node : NONE;
    if (scope === NONE) {
      const hop = this.paths.edgesTo(node).pop();
      if (hop && graph.isContext(hop.from)) scope = hop.from;
    }
    if (scope === NONE) return '';
    let fallback = '';
    const queue = [scope];
    const seen = new Set(queue);
    for (let at = 0; at < queue.length && at < 200; at++) {
      for (let r = graph.firstRetainer[queue[at]]; r < graph.firstRetainer[queue[at] + 1]; r++) {
        const from = graph.retainerNode[r];
        if (seen.has(from)) continue;
        seen.add(from);
        if (graph.isContext(from)) queue.push(from);
        if (graph.type[from] !== graph.T.closure || !graph.closureLocation(from)) continue;
        const text = this.describe(from);
        if (graph.nodeText(from)) return text;
        fallback ||= text;
      }
    }
    return fallback;
  }

  steps(node) {
    const { graph } = this;
    const steps = [];
    let label = '';
    for (const hop of this.paths.edgesTo(node)) {
      label = this.edgeLabel(hop) || label;
      if (hop.to !== node && graph.isPlumbing(hop.to)) continue;
      const last = steps[steps.length - 1];
      const repeats = last && label !== '' && last.label === label && graph.classIds[last.node] === graph.classIds[hop.to];
      if (repeats && hop.to !== node) last.repeat++;
      else steps.push({ label, node: hop.to, repeat: 1 });
      label = '';
    }
    return steps;
  }

  pathText(node) {
    let steps = this.steps(node);
    const skipped = steps.length - MAX_PATH_STEPS;
    if (skipped > 0) steps = [...steps.slice(0, MAX_PATH_STEPS / 2), null, ...steps.slice(-MAX_PATH_STEPS / 2)];
    return steps.map((step) => {
      if (step === null) return `(${skipped} steps left out)`;
      const what = `${step.label ? `${step.label}: ` : ''}${this.describe(step.node)}`;
      return step.repeat > 1 ? `${what} (repeated ${step.repeat} times)` : what;
    });
  }

  holderText(node) {
    const last = this.steps(node).pop();
    const what = this.describe(node);
    return last?.label ? `${what} in ${last.label}` : what;
  }

  // Walks backwards from surviving objects through other new objects until it meets
  // objects that already existed at the baseline. Those are the places to fix.
  holdersOf(group, birth, ownerOf) {
    const { graph } = this;
    const hits = new Map();
    for (const sample of group.samples) {
      const seen = new Set([sample]);
      const queue = [sample];
      const found = new Set();
      for (let at = 0; at < queue.length && seen.size < HOLDER_SEARCH_LIMIT; at++) {
        const node = queue[at];
        for (let r = graph.firstRetainer[node]; r < graph.firstRetainer[node + 1]; r++) {
          const from = graph.retainerNode[r];
          if (seen.has(from) || graph.idom[from] === NONE) continue;
          seen.add(from);
          if (birth[from] > 0) queue.push(from);
          else found.add(ownerOf(from));
        }
      }
      for (const node of found) hits.set(node, (hits.get(node) ?? 0) + 1);
    }
    const common = [...hits].filter(([, count]) => count * 2 >= group.samples.length);
    const real = common.filter(([node]) => graph.type[node] !== graph.T.synthetic);
    return (real.length > 0 ? real : common)
      .sort((a, b) => b[1] - a[1] || graph.retained[b[0]] - graph.retained[a[0]])
      .map(([node]) => node);
  }

  // One surviving object per class, shown with the last hops that lead to it.
  examplesOf(group) {
    return [...group.contents.values()]
      .filter((content) => !content.headless)
      .sort((a, b) => b.bytes - a.bytes)
      .slice(0, 2)
      .map((content) => {
        const route = this.pathText(content.example);
        return { objectId: this.graph.id[content.example], path: route.length > 4 ? ['...', ...route.slice(-4)] : route };
      });
  }

  adviceFor(node, group, holders) {
    const { graph } = this;
    if (group.verdict === 'churn') return '';
    if (group.verdict === 'plateau') return 'growth stopped, which is what warm up or a bounded cache looks like. Check the limit if this is a cache';
    if (holders.length > 1 && (group.generic || !holders.includes(group.owner))) {
      return `the same objects are held by ${holders.length} places at once. Removing them from only one frees nothing`;
    }
    const name = graph.nodeText(node);
    const trail = [...this.steps(node), ...(group.samples.length ? this.steps(group.samples[0]) : [])];
    const labels = trail.map((step) => step.label);
    const eventAt = labels.findIndex((label) => label === '._events' || label === '.<symbol kEvents>');
    if (eventAt !== NONE) {
      const event = labels[eventAt] === '._events' ? labels[eventAt + 1]?.replace(/^\./, '') : '';
      return `listeners pile up${event && !event.startsWith('[') ? ` for event "${event}"` : ''}. Pair every on() with off(), or use once() or an AbortSignal`;
    }
    if (name === 'Promise') {
      return 'a long lived promise collects reactions. Promise.race() or then() on it in a loop adds one per call, so race against a fresh promise';
    }
    if (/^(Map|Set)$/.test(name)) return `entries are added and never deleted. Delete them when done, or bound the ${name} by size or age`;
    if (/Timer|Timeout|PriorityQueue/.test(name)) return 'timers are still scheduled. Clear them when their owner goes away';
    if (name === 'Array') return 'items are pushed and never removed. Trim it, or keep an aggregate instead of the raw items';
    if (this.isDictionary(node)) return 'an object is used as an unbounded dictionary. Delete keys, or use a Map with a size limit';
    if (graph.isContext(node)) return 'a variable captured by a closure keeps this alive. Reset it, or move it out of the long lived scope';
    return '';
  }
}

function buildReport(graph, digests, analysis, options) {
  const { candidates, birth, ownerOf, bornBytes } = analysis;
  const narrator = new Narrator(graph, options);
  const findings = [];
  let ignored = 0;
  for (const group of candidates) {
    if (findings.length >= options.top && !(group.verdict === 'leak' || group.verdict === 'suspect')) break;
    const holders = narrator.holdersOf(group, birth, ownerOf);
    const primary = group.generic && holders.length > 0 ? holders[0] : group.owner;
    const others = holders.filter((node) => node !== primary);
    const holderText = narrator.holderText(primary);
    const route = narrator.pathText(primary);
    if (options.ignore && options.ignore.test(`${holderText}\n${route.join('\n')}`)) {
      ignored++;
      continue;
    }
    const intervals = digests.length - 1;
    const growth = group.series[group.series.length - 1] - group.series[0];
    findings.push({
      verdict: group.verdict,
      trend: group.trend,
      holder: holderText,
      holderId: graph.id[primary],
      visibleTo: narrator.scopeText(primary),
      path: route,
      sharedWith: others.slice(0, 5).map((node) => ({ holder: narrator.holderText(node), path: narrator.pathText(node) })),
      bornAndAliveBytes: group.bytes,
      objects: group.objects,
      survivorsByInterval: group.births,
      seriesUnit: group.unit,
      series: group.series,
      growthPerInterval: growth / intervals,
      bytesPerOperation: options.ops ? group.bytes / (options.ops * intervals) : null,
      contents: [...group.contents]
        .sort((a, b) => b[1].bytes - a[1].bytes)
        .slice(0, 5)
        .map(([label, { count, bytes, headless }]) => ({
          class: headless ? `${graph.classNames[label]} backing store` : graph.classNames[label],
          count,
          bytes,
        })),
      examples: narrator.examplesOf(group),
      advice: narrator.adviceFor(primary, group, holders),
    });
  }
  const has = (verdict) => findings.some((finding) => finding.verdict === verdict);
  return {
    verdict: has('leak') ? 'leak' : has('suspect') ? 'suspect' : 'clean',
    snapshots: digests.map(({ file, nodeCount, liveBytes }) => ({ file, objects: nodeCount, liveBytes })),
    bornAndAliveBytes: bornBytes,
    ignored,
    findings,
  };
}

function normalizeOptions(options = {}) {
  const merged = {
    minBytes: options.minBytes ?? DEFAULT_MIN_BYTES,
    top: options.top ?? DEFAULT_TOP,
    ops: options.ops ?? null,
    ignore: options.ignore ?? null,
    showNames: options.showNames ?? false,
    force: options.force ?? false,
  };
  if (!(merged.minBytes > 0)) throw new TypeError('minBytes must be a positive number');
  if (!Number.isInteger(merged.top) || merged.top < 1) throw new TypeError('top must be a positive integer');
  if (merged.ops !== null && !(merged.ops > 0)) throw new TypeError('ops must be a positive number');
  if (merged.ignore !== null && !(merged.ignore instanceof RegExp)) throw new TypeError('ignore must be a RegExp');
  if (merged.ignore) merged.ignore = new RegExp(merged.ignore.source, merged.ignore.flags.replace(/[gy]/g, ''));
  return merged;
}

async function analyzeSnapshots(files, options) {
  const settings = normalizeOptions(options);
  if (!Array.isArray(files) || files.length < 2) {
    throw new SnapshotError('at least two snapshots of the same process are needed, three or more to confirm a leak');
  }
  if (files.length > 200) throw new SnapshotError('at most 200 snapshots can be compared');
  const digests = [];
  let graph;
  for (const file of files) {
    graph = null;
    graph = (await loadSnapshot(file)).analyze();
    const digest = digestOf(graph, file);
    if (digests.length > 0 && !settings.force) assertSameProcess(digests[digests.length - 1], digest);
    digests.push(digest);
  }
  return buildReport(graph, digests, attribute(graph, digests, settings), settings);
}

const settle = () => new Promise((resolve) => setImmediate(() => setImmediate(resolve)));

// Runs an operation in rounds inside this process, snapshots between rounds and
// attributes whatever keeps growing. Meant for a test suite.
async function checkForLeaks(operation, options = {}) {
  const { iterations = 100, rounds = 3, warmup = iterations, tmpDir = os.tmpdir(), ...rest } = options;
  if (typeof operation !== 'function') throw new TypeError('checkForLeaks needs a function to run');
  for (const [name, value, least] of [['iterations', iterations, 1], ['rounds', rounds, 1], ['warmup', warmup, 0]]) {
    if (!Number.isInteger(value) || value < least) throw new TypeError(`${name} must be an integer of at least ${least}`);
  }
  const settings = normalizeOptions({ ops: iterations, ...rest });
  // Snapshots contain every string in the heap, secrets included. mkdtemp gives 0700.
  const directory = fs.mkdtempSync(path.join(tmpDir, 'heap-leak-'));
  try {
    const files = [];
    let index = 0;
    for (; index < warmup; index++) await operation(index);
    for (let round = 0; round <= rounds; round++) {
      if (round > 0) for (let i = 0; i < iterations; i++) await operation(index++);
      await settle();
      const file = path.join(directory, `${String(round).padStart(3, '0')}.heapsnapshot`);
      v8.writeHeapSnapshot(file);
      files.push(file);
    }
    return await analyzeSnapshots(files, settings);
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
}

function formatBytes(bytes) {
  const sign = bytes < 0 ? '-' : '';
  let value = Math.abs(bytes);
  for (const unit of ['B', 'KB', 'MB', 'GB']) {
    if (value < 1024 || unit === 'GB') return `${sign}${value.toFixed(unit === 'B' ? 0 : 1)} ${unit}`;
    value /= 1024;
  }
  return '';
}

const VERDICT_TEXT = {
  leak: 'LEAK',
  suspect: 'SUSPECT',
  plateau: 'PLATEAU',
  churn: 'CHURN',
};

function formatReport(report) {
  const lines = [];
  lines.push(`Heap over ${report.snapshots.length} snapshots: ${report.snapshots.map((s) => formatBytes(s.liveBytes)).join(' -> ')}`);
  lines.push(`Born after the baseline and still alive: ${formatBytes(report.bornAndAliveBytes)}`);
  if (report.snapshots.length === 2) lines.push('Only one interval, so growth cannot be told from warm up. Add a third snapshot to confirm.');
  if (report.ignored > 0) lines.push(`Ignored by pattern: ${report.ignored}`);
  report.findings.forEach((finding, at) => {
    const show = finding.seriesUnit === 'bytes' ? formatBytes : (n) => String(Math.round(n));
    lines.push('');
    lines.push(`${at + 1}. ${VERDICT_TEXT[finding.verdict]}  ${formatBytes(finding.bornAndAliveBytes)} in ${finding.objects} objects`);
    lines.push(`   Holder     ${finding.holder} @${finding.holderId}`);
    if (finding.visibleTo) lines.push(`   Visible to ${finding.visibleTo}`);
    finding.path.forEach((step, depth) => lines.push(`   ${depth === 0 ? 'Path       ' : `           ${'  '.repeat(Math.min(depth, 12))}`}${step}`));
    lines.push(`   Contents   ${finding.contents.map((c) => `${c.class}${c.count ? ` x${c.count}` : ''} ${formatBytes(c.bytes)}`).join(', ')}`);
    const seriesName = finding.seriesUnit === 'bytes' ? 'Size      ' : 'Live count';
    lines.push(`   ${seriesName} ${finding.series.map(show).join(' -> ')}`);
    lines.push(`   Survivors  ${finding.survivorsByInterval.join(', ')} per interval`);
    if (finding.bytesPerOperation !== null) lines.push(`   Per op     ${formatBytes(finding.bytesPerOperation)}`);
    for (const other of finding.sharedWith) lines.push(`   Also held  ${other.holder} via ${other.path.join(' > ')}`);
    for (const example of finding.examples) lines.push(`   Example    ${example.path.join(' > ')} @${example.objectId}`);
    if (finding.advice) lines.push(`   Advice     ${finding.advice}`);
  });
  lines.push('');
  lines.push(`Verdict: ${report.verdict}`);
  return lines.join('\n');
}

function parseSize(text) {
  const match = /^(\d+(?:\.\d+)?)\s*(B|KB|MB|GB)?$/i.exec(text);
  if (!match) throw new SnapshotError(`bad size "${text}", use forms like 500KB or 2MB`);
  const scale = { B: 1, KB: 1024, MB: 1024 ** 2, GB: 1024 ** 3 };
  return Number(match[1]) * scale[(match[2] ?? 'B').toUpperCase()];
}

const USAGE = `Usage: node HeapLeakAttributor.js [options] <oldest.heapsnapshot> <next> [...]

Snapshots must come from one process, oldest first. Plain and gzip files both work.

  --min-bytes SIZE   hide holders that gained less than this (default 64KB)
  --top N            how many holders to print, leaks and suspects always print (default 10)
  --ops N            operations run between snapshots, prints bytes per operation
  --ignore REGEX     drop findings whose holder or path matches
  --fail-on LEVEL    leak, suspect or never (default leak)
  --show-names       print property names that look like data instead of redacting them
  --force            skip the check that all snapshots come from one process
  --json             print the full report as JSON
  --help             print this text

Exit codes: 0 passed, 1 growth at or above --fail-on, 2 bad input or usage.`;

function parseArguments(argv) {
  const files = [];
  const options = { failOn: 'leak', json: false };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const value = () => {
      if (++i >= argv.length) throw new SnapshotError(`${arg} needs a value`);
      return argv[i];
    };
    const positiveInteger = () => {
      const text = value();
      if (!/^[1-9]\d{0,11}$/.test(text)) throw new SnapshotError(`${arg} needs a positive integer`);
      return Number(text);
    };
    switch (arg) {
      case '--min-bytes':
        options.minBytes = parseSize(value());
        if (options.minBytes <= 0) throw new SnapshotError('--min-bytes must be above zero');
        break;
      case '--top': options.top = positiveInteger(); break;
      case '--ops': options.ops = positiveInteger(); break;
      case '--ignore':
        try {
          options.ignore = new RegExp(value());
        } catch (error) {
          if (error instanceof SnapshotError) throw error;
          throw new SnapshotError(`bad --ignore pattern: ${error.message}`);
        }
        break;
      case '--fail-on':
        options.failOn = value();
        if (!['leak', 'suspect', 'never'].includes(options.failOn)) throw new SnapshotError('--fail-on takes leak, suspect or never');
        break;
      case '--show-names': options.showNames = true; break;
      case '--force': options.force = true; break;
      case '--json': options.json = true; break;
      case '--help': options.help = true; break;
      default:
        if (arg.startsWith('--')) throw new SnapshotError(`unknown option ${arg}`);
        files.push(arg);
    }
  }
  return { files, options };
}

async function main(argv) {
  try {
    const { files, options } = parseArguments(argv);
    if (options.help) {
      process.stdout.write(`${USAGE}\n`);
      return 0;
    }
    if (files.length === 0) {
      process.stderr.write(`${USAGE}\n`);
      return 2;
    }
    const report = await analyzeSnapshots(files, options);
    process.stdout.write(`${options.json ? JSON.stringify(report, null, 2) : formatReport(report)}\n`);
    if (options.failOn === 'never' || report.verdict === 'clean') return 0;
    return report.verdict === 'leak' || options.failOn === 'suspect' ? 1 : 0;
  } catch (error) {
    process.stderr.write(`error: ${error instanceof SnapshotError ? error.message : error.stack}\n`);
    return 2;
  }
}

module.exports = {
  analyzeSnapshots,
  checkForLeaks,
  formatReport,
  loadSnapshot,
  SnapshotError,
  SnapshotParser,
};

if (require.main === module) {
  main(process.argv.slice(2)).then((code) => {
    process.exitCode = code;
  });
}
