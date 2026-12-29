'use strict';

const assert = require('node:assert/strict');
const { execFileSync, spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { after, before, test } = require('node:test');
const zlib = require('node:zlib');

const { analyzeSnapshots, checkForLeaks, formatReport, loadSnapshot, SnapshotError, SnapshotParser } = require('./HeapLeakAttributor.js');

const TOOL = path.join(__dirname, 'HeapLeakAttributor.js');
const NODE_TYPES = ['hidden', 'array', 'string', 'object', 'code', 'closure', 'regexp', 'number', 'native', 'synthetic',
  'concatenated string', 'sliced string', 'symbol', 'bigint', 'object shape'];
const EDGE_TYPES = ['context', 'element', 'property', 'internal', 'hidden', 'shortcut', 'weak'];

let dir;
before(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'heap-leak-test-'));
});
after(() => fs.rmSync(dir, { recursive: true, force: true }));

// nodes: [type, name, id, size], edges: [from, type, name or index, to]
function snapshotText(nodes, edges, extraStrings = []) {
  const strings = [];
  const intern = (text) => {
    let at = strings.indexOf(text);
    if (at < 0) at = strings.push(text) - 1;
    return at;
  };
  const nodeRows = [];
  const edgeRows = [];
  nodes.forEach(([type, name, id, size], i) => {
    const own = edges.filter((edge) => edge[0] === i);
    nodeRows.push(NODE_TYPES.indexOf(type), intern(name), id, size, own.length, 0, 0);
    for (const [, kind, label, to] of own) {
      edgeRows.push(EDGE_TYPES.indexOf(kind), typeof label === 'number' ? label : intern(label), to * 7);
    }
  });
  strings.push(...extraStrings);
  return JSON.stringify({
    snapshot: {
      meta: {
        node_fields: ['type', 'name', 'id', 'self_size', 'edge_count', 'trace_node_id', 'detachedness'],
        node_types: [NODE_TYPES, 'string', 'number', 'number', 'number', 'number', 'number'],
        edge_fields: ['type', 'name_or_index', 'to_node'],
        edge_types: [EDGE_TYPES, 'string_or_number', 'node'],
        location_fields: ['object_index', 'script_id', 'line', 'column'],
      },
      node_count: nodes.length,
      edge_count: edges.length,
    },
    nodes: nodeRows,
    edges: edgeRows,
    trace_tree: [{ odd: 'a ] } " \\ b' }],
    locations: [],
    strings,
  });
}

function save(name, text) {
  const file = path.join(dir, name);
  fs.writeFileSync(file, text);
  return file;
}

function parse(text, size) {
  const parser = new SnapshotParser();
  const bytes = Buffer.from(text);
  for (let at = 0; at < bytes.length; at += size) parser.push(bytes.subarray(at, at + size));
  return parser.finish();
}

const SMALL = () =>
  snapshotText(
    [['synthetic', '', 1, 0], ['object', 'Caf\u00e9 "q" \\ \u{1F600}', 3, 16], ['string', 'x'.repeat(5000), 5, 5000]],
    [[0, 'element', 1, 1], [1, 'property', 'text', 2]],
    [`${'y'.repeat(1021)}\u0001tail`],
  );

test('parsing does not depend on where chunks are cut', () => {
  const text = SMALL();
  for (const size of [1, 2, 3, 7, 64, text.length]) {
    const graph = parse(text, size);
    assert.equal(graph.nodeText(1), 'Caf\u00e9 "q" \\ \u{1F600}');
    assert.equal(graph.nodeText(2), 'x'.repeat(1024));
    assert.equal(graph.selfSize[2], 5000);
    assert.equal(graph.text(graph.stringCount - 1), 'y'.repeat(1021), 'an escape cut by the length cap is dropped');
  }
});

test('every truncated prefix is rejected', () => {
  const text = SMALL().replace(/x{5000}/, 'x').replace(/y{1021}/, 'y');
  for (let end = 0; end < Buffer.byteLength(text); end++) {
    const parser = new SnapshotParser();
    parser.push(Buffer.from(text).subarray(0, end));
    assert.throws(() => parser.finish(), /truncated/, `prefix of ${end} bytes`);
  }
});

test('damaged snapshots fail with a reason', () => {
  const good = SMALL();
  const cases = [
    [good.replace('"node_count":3', '"node_count":4'), /header declares 4/],
    [good.replace('"node_count":3', '"node_count":2'), /more nodes/],
    [good.replace('"edge_count":2', '"edge_count":1'), /more edges/],
    [good.replace('"self_size"', '"other_size"'), /lacks the "self_size" field/],
    [good.replace('"nodes":[', '"nodes":[-'), /unexpected byte/],
    [good.replace('"nodes":[', '"nodes":[1 2,'), /missing comma/],
    [good.replace('"nodes":[', '"nodes":[,'), /empty value/],
    [`${good}x`, /unexpected data after/],
    ['[]', /not a heap snapshot/],
    ['{"nodes":[1]}', /before the snapshot header/],
  ];
  for (const [text, reason] of cases) {
    assert.throws(() => parse(text, 4096), (error) => error instanceof SnapshotError && reason.test(error.message), String(reason));
  }
});

test('dominators and retained sizes match a brute force check on random graphs', () => {
  let seed = 12345;
  const random = (n) => {
    seed = (Math.imul(seed, 1103515245) + 12345) >>> 0;
    return (seed >>> 8) % n;
  };
  for (let round = 0; round < 400; round++) {
    const n = 2 + random(24);
    const nodes = Array.from({ length: n }, (_, i) => (i === 0 ? ['synthetic', '', 1, 0] : ['object', `N${i}`, i * 2 + 1, 1 + random(100)]));
    const edges = [];
    for (let i = 0; i < n * (1 + random(3)); i++) edges.push([random(n), random(8) === 0 ? 'weak' : 'property', 'p', random(n)]);
    const graph = parse(snapshotText(nodes, edges), 1 << 16).analyze();
    const reach = (removed) => {
      const seen = new Set(removed === 0 ? [] : [0]);
      const queue = [...seen];
      while (queue.length) {
        const from = queue.pop();
        for (const [a, kind, , b] of edges) {
          if (a === from && kind !== 'weak' && b !== removed && !seen.has(b)) {
            seen.add(b);
            queue.push(b);
          }
        }
      }
      return seen;
    };
    const live = reach(-1);
    for (let d = 0; d < n; d++) {
      if (!live.has(d)) {
        assert.equal(graph.idom[d], -1);
        continue;
      }
      const without = reach(d);
      const lost = [...live].filter((node) => !without.has(node));
      assert.equal(graph.retained[d], lost.reduce((sum, node) => sum + nodes[node][3], 0), `round ${round} node ${d}`);
    }
  }
});

test('a WeakMap value is charged to its key, not to the table', () => {
  const label = '1 / part of key (Key @5) -> value (Value @7) pair in WeakMap (table @9)';
  const graph = parse(
    snapshotText(
      [['synthetic', '', 1, 0], ['object', 'Holder', 3, 8], ['object', 'Key', 5, 8], ['object', 'Value', 7, 1000], ['array', '', 9, 8]],
      [[0, 'element', 1, 1], [0, 'element', 2, 4], [1, 'property', 'key', 2], [2, 'internal', label, 3], [4, 'internal', label, 3]],
    ),
    4096,
  ).analyze();
  assert.equal(graph.retained[2], 1008);
  assert.equal(graph.retained[4], 8);
});

const APP = `
const v8 = require('node:v8');
const { EventEmitter } = require('node:events');
class Session { constructor(i) { this.token = 'private-token-' + i; this.pad = new Array(20).fill(i + 0.5); } }
class Audit { constructor(i) { this.pad = new Array(20).fill(i + 0.5); } }
class Evicted { constructor(i) { this.pad = new Array(60).fill(i + 0.5); } }
class Warm { constructor(i) { this.pad = new Array(60).fill(i + 0.5); } }
const sessions = new Map(), byId = new Map(), log = [], lru = new Map(), warm = new Map(), dictionary = {};
const bus = new EventEmitter().setMaxListeners(0);
const forever = new Promise(() => {});
const controller = new AbortController();
require('node:events').setMaxListeners(0, controller.signal);
let n = 0;
function handleRequest() {
  const i = ++n;
  sessions.set('s' + i, new Session(i));
  const audit = new Audit(i);
  byId.set(i, audit);
  log.push(audit);
  lru.set(i, new Evicted(i));
  if (lru.size > 600) lru.delete(lru.keys().next().value);
  if (warm.size < 1200) warm.set(i, new Warm(i));
  dictionary['person' + i + '@mail.example'] = { note: 'n' + i, pad: [i + 0.5, i + 1.5, i + 2.5] };
  bus.on('update', () => i);
  controller.signal.addEventListener('abort', () => i);
  Promise.race([forever, Promise.resolve(i)]);
}
globalThis.handleRequest = handleRequest;
(async () => {
  for (let i = 0; i < 700; i++) handleRequest();
  for (let round = 0; round < 4; round++) {
    if (round) for (let i = 0; i < 800; i++) handleRequest();
    await new Promise((resolve) => setTimeout(resolve, 10));
    v8.writeHeapSnapshot(process.argv[2] + '/' + round + '.heapsnapshot');
  }
})();
`;

let series;
function realSeries(name) {
  const target = path.join(dir, name);
  fs.mkdirSync(target);
  execFileSync(process.execPath, [save(`${name}.js`, APP), target]);
  return [0, 1, 2, 3].map((round) => path.join(target, `${round}.heapsnapshot`));
}

test('real process: each planted leak is pinned to its holder', async () => {
  series = realSeries('first');
  const report = await analyzeSnapshots(series, { minBytes: 32 * 1024, ops: 800, top: 50 });
  const find = (text) => report.findings.find((finding) => finding.holder.includes(text));
  const holdsClass = (finding, name) => finding.contents.some((content) => content.class === name);

  const sessions = find('variable sessions');
  assert.equal(sessions.verdict, 'leak');
  assert.deepEqual(sessions.survivorsByInterval.length, 3);
  assert.equal(sessions.contents[0].class, 'Session');
  assert.equal(sessions.contents[0].count, 2400);
  assert.match(sessions.visibleTo, /first\.js:\d+:\d+$/);

  const listeners = find('.update');
  assert.equal(listeners.verdict, 'leak');
  assert.match(listeners.advice, /event "update"/);

  const signal = report.findings.find((finding) => finding.path.some((step) => step.includes('kEvents')));
  assert.equal(signal.verdict, 'leak');
  assert.ok(!signal.holder.startsWith('Listener'), 'a linked list is blamed on its owner, not on its old tail');
  assert.match(signal.advice, /AbortSignal/);

  const reactions = find('Promise in variable forever');
  assert.equal(reactions.verdict, 'leak');
  assert.match(reactions.advice, /Promise\.race/);

  const dictionary = find('variable dictionary');
  assert.equal(dictionary.verdict, 'leak');
  assert.match(dictionary.advice, /unbounded dictionary/);

  const shared = report.findings.find((finding) => holdsClass(finding, 'Audit'));
  assert.equal(shared.verdict, 'leak');
  const places = [shared.holder, ...shared.sharedWith.map((other) => other.holder)].join('|');
  assert.match(places, /variable byId/);
  assert.match(places, /variable log/);
  assert.match(shared.advice, /held by 2 places/);

  for (const finding of report.findings.filter((f) => f.verdict === 'leak' || f.verdict === 'suspect')) {
    assert.ok(!/variable (lru|warm)$/.test(finding.holder), `${finding.holder} is bounded and must not be a leak`);
  }
  assert.equal(find('variable warm').verdict, 'plateau');

  const text = formatReport(report) + JSON.stringify(report);
  assert.ok(text.split('\n').length < 1000, 'long chains are collapsed');
  assert.ok(!text.includes('mail.example'), 'keys that are data stay out of the report');
  assert.ok(!text.includes('private-token'), 'string contents stay out of the report');
});

test('two snapshots can only raise suspicion', async () => {
  const report = await analyzeSnapshots(series.slice(0, 2));
  assert.equal(report.verdict, 'suspect');
});

test('gzip input gives the same report and a cut gzip file is an error', async () => {
  const zipped = series.map((file) => save(`${path.basename(file)}.gz`, zlib.gzipSync(fs.readFileSync(file), { level: 1 })));
  const strip = (report) => ({ ...report, snapshots: undefined });
  assert.deepEqual(strip(await analyzeSnapshots(zipped)), strip(await analyzeSnapshots(series)));
  const cut = save('cut.gz', fs.readFileSync(zipped[0]).subarray(0, 100000));
  await assert.rejects(loadSnapshot(cut), /gzip data is damaged or cut short/);
});

test('snapshots from another process or in the wrong order are refused', async () => {
  const other = realSeries('second');
  await assert.rejects(analyzeSnapshots([series[0], other[1]]), /do not look like the same process/);
  await assert.rejects(analyzeSnapshots([series[1], series[0]]), /looks older/);
  await assert.rejects(analyzeSnapshots([series[0]]), /at least two/);
  const renamed = [['100', 0], ['200', 1]].map(([pid, at]) => {
    const file = path.join(dir, `Heap.20260101.000000.${pid}.0.00${at}.heapsnapshot`);
    fs.copyFileSync(series[at], file);
    return file;
  });
  await assert.rejects(analyzeSnapshots(renamed), /different processes or threads/);
});

test('command line exit codes', () => {
  const run = (...args) => spawnSync(process.execPath, [TOOL, ...args], { encoding: 'utf8' });
  assert.equal(run(...series).status, 1);
  assert.equal(run('--fail-on', 'never', ...series).status, 0);
  assert.equal(run('--min-bytes', '1GB', ...series).status, 0);
  assert.equal(run('--ignore', '.', ...series).status, 0);
  assert.equal(run(...series.slice(0, 2)).status, 0);
  assert.equal(run('--fail-on', 'suspect', ...series.slice(0, 2)).status, 1);
  assert.equal(JSON.parse(run('--json', ...series).stdout).verdict, 'leak');
  for (const bad of [[], ['--nope', 'a', 'b'], ['--top'], ['--top', '0', 'a', 'b'], ['--min-bytes', 'x', 'a', 'b'], ['missing-a', 'missing-b']]) {
    const result = run(...bad);
    assert.equal(result.status, 2, bad.join(' '));
    assert.ok(result.stderr.length > 0);
  }
  assert.equal(run('--help').status, 0);
});

test('checkForLeaks separates a leaking operation from a clean one', async () => {
  const kept = [];
  const leaking = await checkForLeaks(async (i) => kept.push({ row: new Array(50).fill(i + 0.5) }), { iterations: 400, tmpDir: dir });
  assert.equal(leaking.verdict, 'leak');
  assert.match(leaking.findings[0].holder, /variable kept/);
  kept.length = 0;
  const clean = await checkForLeaks(async (i) => new Array(50).fill(i + 0.5).length, { iterations: 400, tmpDir: dir });
  assert.equal(clean.verdict, 'clean');
  assert.deepEqual(fs.readdirSync(dir).filter((name) => name.startsWith('heap-leak-')), [], 'snapshots are deleted');
  await assert.rejects(checkForLeaks(null), TypeError);
  await assert.rejects(checkForLeaks(() => {}, { rounds: 0 }), TypeError);
});
