from collections import List
from math import sqrt, log, cos
from sys import argv, exit

alias ENC_F32 = 0
alias ENC_I8 = 1
alias ENC_BIN = 2
alias ENC_BIN_RESCORE = 3
alias ENCODING_COUNT = 4

alias DEFAULT_K = 10
alias DEFAULT_TARGET = 0.95
alias DEFAULT_FLOOR = 0.80
alias DEFAULT_OVERSAMPLE = 4
alias DEFAULT_HOLDOUT = 256
alias Z_ONE_SIDED_95 = 1.6448536269514722
alias TIE_EPS = 1.0e-6
alias MIN_CONFIDENT_QUERIES = 200
alias NOT_MRL_RATIO = 1.15
alias MAX_ABS_FLOAT = 3.0e38
alias NO_SELF = -1

alias EXIT_OK = 0
alias EXIT_INPUT_ERROR = 1
alias EXIT_NO_CONFIG = 2


# ---------------------------------------------------------------------------
# Formatting helpers. String(Float64) prints every digit, which makes a report
# unreadable, so numbers go through fixed point formatting here.
# ---------------------------------------------------------------------------


fn fmt(x: Float64, places: Int) -> String:
    var neg = x < 0.0
    var v = -x if neg else x
    var scale = 1
    for _ in range(places):
        scale *= 10
    var n = Int(v * Float64(scale) + 0.5)
    var whole = n // scale
    var frac = n % scale
    var s = String(whole)
    if places > 0:
        var fs = String(frac)
        while len(fs) < places:
            fs = "0" + fs
        s += "." + fs
    if neg and n != 0:
        return "-" + s
    return s


fn lpad(s: String, width: Int) -> String:
    var out = s
    while len(out) < width:
        out = " " + out
    return out


fn rpad(s: String, width: Int) -> String:
    var out = s
    while len(out) < width:
        out += " "
    return out


fn human_bytes(b: Int) -> String:
    var v = Float64(b)
    if v >= 1073741824.0:
        return fmt(v / 1073741824.0, 2) + " GiB"
    if v >= 1048576.0:
        return fmt(v / 1048576.0, 2) + " MiB"
    if v >= 1024.0:
        return fmt(v / 1024.0, 1) + " KiB"
    return String(b) + " B"


fn encoding_name(enc: Int) -> String:
    if enc == ENC_F32:
        return "float32"
    if enc == ENC_I8:
        return "int8"
    if enc == ENC_BIN:
        return "binary"
    return "binary+rescore"


# ---------------------------------------------------------------------------
# Dense row major matrix. Rows are embeddings, columns are dimensions in the
# order the model emitted them, which for a Matryoshka model means the most
# important dimensions come first.
# ---------------------------------------------------------------------------


struct Matrix(Movable):
    var rows: Int
    var dim: Int
    var data: List[Float32]

    fn __init__(out self, rows: Int, dim: Int):
        self.rows = rows
        self.dim = dim
        self.data = List[Float32]()
        for _ in range(rows * dim):
            self.data.append(0.0)

    fn __init__(out self, rows: Int, dim: Int, owned data: List[Float32]):
        self.rows = rows
        self.dim = dim
        self.data = data^

    fn __moveinit__(out self, owned existing: Self):
        self.rows = existing.rows
        self.dim = existing.dim
        self.data = existing.data^

    fn at(self, r: Int, c: Int) -> Float32:
        return self.data[r * self.dim + c]


fn load_csv(path: String) raises -> Matrix:
    # One embedding per line, comma separated. Blank lines and lines starting
    # with # are skipped. Every failure names the file and line so a bad export
    # can be fixed without guessing.
    var text = String("")
    with open(path, "r") as f:
        text = f.read()
    var lines = text.split("\n")
    var dim = -1
    var rows = 0
    var values = List[Float32]()
    for li in range(len(lines)):
        var line = String(lines[li].strip())
        if len(line) == 0 or line.startswith("#"):
            continue
        var fields = line.split(",")
        if dim == -1:
            dim = len(fields)
        elif len(fields) != dim:
            raise Error(
                path + ":" + String(li + 1) + ": expected " + String(dim)
                + " values, found " + String(len(fields))
            )
        for fi in range(len(fields)):
            var cell = String(fields[fi].strip())
            var v: Float64 = 0.0
            try:
                v = atof(cell)
            except:
                raise Error(path + ":" + String(li + 1) + ": column " + String(fi + 1) + " is not a number: '" + cell + "'")
            if v != v or v > MAX_ABS_FLOAT or v < -MAX_ABS_FLOAT:
                raise Error(path + ":" + String(li + 1) + ": column " + String(fi + 1) + " is NaN or infinite")
            values.append(Float32(v))
        rows += 1
    if rows == 0:
        raise Error(path + ": no embeddings found")
    return Matrix(rows, dim, values^)


fn prefix_normalized(m: Matrix, d: Int, mut zero_rows: Int) -> Matrix:
    # Keeps the first d dimensions of every row and L2 normalizes the result.
    # Truncating a Matryoshka embedding without renormalizing it silently turns
    # cosine similarity into a dot product with a per row bias, which is the
    # most common bug in hand rolled truncation code.
    var out = Matrix(m.rows, d)
    zero_rows = 0
    for r in range(m.rows):
        var base = r * m.dim
        var ss: Float64 = 0.0
        for c in range(d):
            var x = Float64(m.data[base + c])
            ss += x * x
        if ss <= 0.0:
            zero_rows += 1
            continue
        var inv = 1.0 / sqrt(ss)
        var ob = r * d
        for c in range(d):
            out.data[ob + c] = Float32(Float64(m.data[base + c]) * inv)
    return out^


fn dot_rows(a: Matrix, i: Int, b: Matrix, j: Int, d: Int) -> Float64:
    var ab = i * a.dim
    var bb = j * b.dim
    var acc: Float32 = 0.0
    for c in range(d):
        acc += a.data[ab + c] * b.data[bb + c]
    return Float64(acc)


fn exact_dot_rows(a: Matrix, i: Int, b: Matrix, j: Int, d: Int) -> Float64:
    # Float64 accumulation for ground truth, so the reference ranking does not
    # inherit float32 rounding noise at the k-th boundary.
    var ab = i * a.dim
    var bb = j * b.dim
    var acc: Float64 = 0.0
    for c in range(d):
        acc += Float64(a.data[ab + c]) * Float64(b.data[bb + c])
    return acc


# ---------------------------------------------------------------------------
# int8 scalar quantization with one symmetric scale per vector.
# ---------------------------------------------------------------------------


fn quantize_i8(m: Matrix, mut codes: List[Int8], mut scales: List[Float32]):
    codes = List[Int8]()
    scales = List[Float32]()
    for r in range(m.rows):
        var base = r * m.dim
        var maxabs: Float64 = 0.0
        for c in range(m.dim):
            var x = Float64(m.data[base + c])
            var ax = -x if x < 0.0 else x
            if ax > maxabs:
                maxabs = ax
        var scale = maxabs / 127.0
        scales.append(Float32(scale))
        for c in range(m.dim):
            if scale == 0.0:
                codes.append(Int8(0))
                continue
            var v = Float64(m.data[base + c]) / scale
            var q = Int(v + 0.5) if v >= 0.0 else -Int(-v + 0.5)
            if q > 127:
                q = 127
            if q < -127:
                q = -127
            codes.append(Int8(q))


fn dot_i8(qa: List[Int8], sa: List[Float32], i: Int, qb: List[Int8], sb: List[Float32], j: Int, d: Int) -> Float64:
    var ab = i * d
    var bb = j * d
    var acc = 0
    for c in range(d):
        acc += Int(qa[ab + c]) * Int(qb[bb + c])
    return Float64(acc) * Float64(sa[i]) * Float64(sb[j])


# ---------------------------------------------------------------------------
# Binary (sign bit) quantization packed into 64 bit words.
# ---------------------------------------------------------------------------


fn popcount64(x: UInt64) -> Int:
    var v = x - ((x >> 1) & UInt64(0x5555555555555555))
    v = (v & UInt64(0x3333333333333333)) + ((v >> 2) & UInt64(0x3333333333333333))
    v = (v + (v >> 4)) & UInt64(0x0F0F0F0F0F0F0F0F)
    return Int((v * UInt64(0x0101010101010101)) >> 56)


fn words_for(d: Int) -> Int:
    return (d + 63) // 64


fn pack_signs(m: Matrix) -> List[UInt64]:
    # Bit c of row r is 1 when the value is strictly positive. Padding bits in
    # the last word stay 0 on both sides, so they never add Hamming distance.
    var words = words_for(m.dim)
    var out = List[UInt64]()
    for _ in range(m.rows * words):
        out.append(UInt64(0))
    for r in range(m.rows):
        var base = r * m.dim
        for c in range(m.dim):
            if m.data[base + c] > 0.0:
                var w = r * words + c // 64
                out[w] = out[w] | (UInt64(1) << UInt64(c % 64))
    return out^


fn hamming(a: List[UInt64], i: Int, b: List[UInt64], j: Int, words: Int) -> Int:
    var total = 0
    var ab = i * words
    var bb = j * words
    for w in range(words):
        total += popcount64(a[ab + w] ^ b[bb + w])
    return total


# ---------------------------------------------------------------------------
# Bounded top k with a deterministic total order: higher score first, lower id
# on equal score. Determinism matters here because the planner compares two
# rankings, and a nondeterministic tie break shows up as fake recall loss.
# ---------------------------------------------------------------------------


struct TopK(Movable):
    var k: Int
    var ids: List[Int]
    var scores: List[Float64]

    fn __init__(out self, k: Int):
        self.k = k
        self.ids = List[Int]()
        self.scores = List[Float64]()

    fn __moveinit__(out self, owned existing: Self):
        self.k = existing.k
        self.ids = existing.ids^
        self.scores = existing.scores^

    fn offer(mut self, id: Int, score: Float64):
        var n = len(self.ids)
        if n == self.k:
            var ls = self.scores[n - 1]
            if score < ls or (score == ls and id > self.ids[n - 1]):
                return
        var pos = n
        while pos > 0:
            var ps = self.scores[pos - 1]
            if ps > score or (ps == score and self.ids[pos - 1] < id):
                break
            pos -= 1
        if n < self.k:
            self.ids.append(0)
            self.scores.append(0.0)
        var j = len(self.ids) - 1
        while j > pos:
            self.ids[j] = self.ids[j - 1]
            self.scores[j] = self.scores[j - 1]
            j -= 1
        self.ids[pos] = id
        self.scores[pos] = score


fn tie_aware_hits(true_scores: List[Float64], kth_true: Float64, k: Int) -> Int:
    # A returned id counts as a hit when its true full dimension score is at
    # least the true k-th score. Plain id overlap punishes a config for picking
    # a different member of a group of exact duplicates, which is common in
    # real corpora (boilerplate chunks, repeated headers) and is not a miss.
    var hits = 0
    for i in range(len(true_scores)):
        if true_scores[i] >= kth_true - TIE_EPS:
            hits += 1
    return hits if hits < k else k


fn shell_sort(mut xs: List[Float64]):
    var gap = len(xs) // 2
    while gap > 0:
        for i in range(gap, len(xs)):
            var tmp = xs[i]
            var j = i
            while j >= gap and xs[j - gap] > tmp:
                xs[j] = xs[j - gap]
                j -= gap
            xs[j] = tmp
        gap //= 2


# ---------------------------------------------------------------------------
# Planner configuration and report.
# ---------------------------------------------------------------------------


struct PlanConfig(Movable):
    var k: Int
    var target: Float64
    var floor: Float64
    var oversample: Int
    var dims: List[Int]
    var verbose: Bool

    fn __init__(out self):
        self.k = DEFAULT_K
        self.target = DEFAULT_TARGET
        self.floor = DEFAULT_FLOOR
        self.oversample = DEFAULT_OVERSAMPLE
        self.dims = List[Int]()
        self.verbose = True

    fn __moveinit__(out self, owned existing: Self):
        self.k = existing.k
        self.target = existing.target
        self.floor = existing.floor
        self.oversample = existing.oversample
        self.dims = existing.dims^
        self.verbose = existing.verbose


struct Report(Movable):
    var cfg_dim: List[Int]
    var cfg_enc: List[Int]
    var mean: List[Float64]
    var lcb: List[Float64]
    var p10: List[Float64]
    var top1: List[Float64]
    var hot_bytes: List[Int]
    var passes: List[Bool]
    var chosen: Int
    var best_effort: Int
    var mrl_warning: Bool
    var evaluated_queries: Int
    var zero_queries: Int
    var zero_corpus: Int

    fn __init__(out self):
        self.cfg_dim = List[Int]()
        self.cfg_enc = List[Int]()
        self.mean = List[Float64]()
        self.lcb = List[Float64]()
        self.p10 = List[Float64]()
        self.top1 = List[Float64]()
        self.hot_bytes = List[Int]()
        self.passes = List[Bool]()
        self.chosen = -1
        self.best_effort = -1
        self.mrl_warning = False
        self.evaluated_queries = 0
        self.zero_queries = 0
        self.zero_corpus = 0

    fn __moveinit__(out self, owned existing: Self):
        self.cfg_dim = existing.cfg_dim^
        self.cfg_enc = existing.cfg_enc^
        self.mean = existing.mean^
        self.lcb = existing.lcb^
        self.p10 = existing.p10^
        self.top1 = existing.top1^
        self.hot_bytes = existing.hot_bytes^
        self.passes = existing.passes^
        self.chosen = existing.chosen
        self.best_effort = existing.best_effort
        self.mrl_warning = existing.mrl_warning
        self.evaluated_queries = existing.evaluated_queries
        self.zero_queries = existing.zero_queries
        self.zero_corpus = existing.zero_corpus

    fn find(self, d: Int, enc: Int) -> Int:
        for i in range(len(self.cfg_dim)):
            if self.cfg_dim[i] == d and self.cfg_enc[i] == enc:
                return i
        return -1


fn hot_bytes_per_vector(d: Int, enc: Int) -> Int:
    # Bytes that must sit in RAM (or on the hot tier) per vector. For
    # binary+rescore the full float32 vectors live on a cold tier and are
    # fetched only for the oversampled candidates, so they are reported apart.
    if enc == ENC_F32:
        return 4 * d
    if enc == ENC_I8:
        return d + 4
    return 8 * words_for(d)


fn default_dims(full: Int) -> List[Int]:
    var out = List[Int]()
    var d = 32
    while d < full:
        out.append(d)
        d *= 2
    out.append(full)
    return out^


fn clean_dims(requested: List[Int], full: Int) -> List[Int]:
    # Sorted, deduplicated, clipped to [1, full], and always ending with the
    # full dimension so the report has an untruncated baseline row.
    var out = List[Int]()
    for i in range(len(requested)):
        var d = requested[i]
        if d < 1 or d > full:
            continue
        var seen = False
        for j in range(len(out)):
            if out[j] == d:
                seen = True
        if not seen:
            out.append(d)
    var has_full = False
    for j in range(len(out)):
        if out[j] == full:
            has_full = True
    if not has_full:
        out.append(full)
    for i in range(1, len(out)):
        var v = out[i]
        var j = i
        while j > 0 and out[j - 1] > v:
            out[j] = out[j - 1]
            j -= 1
        out[j] = v
    return out^


fn prefix_energy(m: Matrix, d: Int) -> Float64:
    # Mean share of squared L2 norm held by the first d dimensions. A model
    # trained with Matryoshka loss packs most of the energy up front. A model
    # that was not shows a share close to d / full, and truncating it is lossy
    # in a way no quantization choice can fix.
    var total: Float64 = 0.0
    var counted = 0
    for r in range(m.rows):
        var base = r * m.dim
        var head: Float64 = 0.0
        var whole: Float64 = 0.0
        for c in range(m.dim):
            var x = Float64(m.data[base + c])
            whole += x * x
            if c < d:
                head += x * x
        if whole > 0.0:
            total += head / whole
            counted += 1
    if counted == 0:
        return 0.0
    return total / Float64(counted)


fn holdout_queries(corpus: Matrix, wanted: Int, mut self_ids: List[Int]) -> Matrix:
    # Deterministic stride sample of corpus rows used as queries. Each query
    # stays in the corpus and its own row is excluded from every search, so the
    # nearest neighbour is never trivially itself.
    var n = wanted
    if n > corpus.rows:
        n = corpus.rows
    var stride = corpus.rows // n
    if stride < 1:
        stride = 1
    var q = Matrix(n, corpus.dim)
    self_ids = List[Int]()
    for i in range(n):
        var r = i * stride
        self_ids.append(r)
        for c in range(corpus.dim):
            q.data[i * corpus.dim + c] = corpus.data[r * corpus.dim + c]
    return q^


# ---------------------------------------------------------------------------
# The planner.
# ---------------------------------------------------------------------------


fn plan(corpus: Matrix, queries: Matrix, self_ids: List[Int], cfg: PlanConfig) raises -> Report:
    var full = corpus.dim
    var n = corpus.rows
    var k = cfg.k
    if queries.dim != full:
        raise Error(
            "query dimension " + String(queries.dim) + " does not match corpus dimension " + String(full)
        )
    if len(self_ids) != queries.rows:
        raise Error("self id list length does not match query count")
    var excluded = 0
    for i in range(len(self_ids)):
        if self_ids[i] != NO_SELF:
            excluded = 1
    if k < 1 or k > n - excluded:
        raise Error("k=" + String(k) + " must be between 1 and " + String(n - excluded) + " for this corpus")
    if cfg.target <= 0.0 or cfg.target > 1.0:
        raise Error("target recall must be in (0, 1]")
    if cfg.floor < 0.0 or cfg.floor > 1.0:
        raise Error("p10 floor must be in [0, 1]")
    if cfg.oversample < 1:
        raise Error("oversample must be at least 1")

    var dims = clean_dims(cfg.dims, full) if len(cfg.dims) > 0 else default_dims(full)
    var report = Report()

    # Ground truth at full dimension, computed once in Float64.
    var zc = 0
    var zq = 0
    var fc = prefix_normalized(corpus, full, zc)
    var fq = prefix_normalized(queries, full, zq)
    report.zero_corpus = zc
    report.zero_queries = zq

    var live = List[Int]()
    var gt_kth = List[Float64]()
    var gt_top1 = List[Float64]()
    for qi in range(queries.rows):
        var qn: Float64 = 0.0
        for c in range(full):
            var x = Float64(queries.data[qi * full + c])
            qn += x * x
        if qn <= 0.0:
            continue
        var top = TopK(k)
        var me = self_ids[qi]
        for r in range(n):
            if r == me:
                continue
            top.offer(r, exact_dot_rows(fq, qi, fc, r, full))
        live.append(qi)
        gt_kth.append(top.scores[k - 1])
        gt_top1.append(top.scores[0])
    report.evaluated_queries = len(live)
    if len(live) == 0:
        raise Error("every query vector has zero norm, nothing to evaluate")

    # Matryoshka sanity check on the smallest truncated candidate.
    if len(dims) > 1:
        var d0 = dims[0]
        var share = prefix_energy(corpus, d0)
        var uniform = Float64(d0) / Float64(full)
        if share < uniform * NOT_MRL_RATIO:
            report.mrl_warning = True

    if cfg.verbose:
        print("corpus " + String(n) + " x " + String(full) + ", queries evaluated " + String(len(live))
              + ", k " + String(k) + ", target recall LCB " + fmt(cfg.target, 3) + ", p10 floor " + fmt(cfg.floor, 3))
        if zc > 0:
            print("warning: " + String(zc) + " corpus rows have zero norm and can only score 0")
        if zq > 0:
            print("warning: " + String(zq) + " query rows have zero norm and were skipped")
        if len(live) < MIN_CONFIDENT_QUERIES:
            print("warning: fewer than " + String(MIN_CONFIDENT_QUERIES)
                  + " queries, the confidence bound is wide and the choice may flip on a bigger sample")
        print("")
        print("prefix energy (share of squared norm held by the first d dims)")
        for di in range(len(dims)):
            var d = dims[di]
            var share = prefix_energy(corpus, d)
            var uniform = Float64(d) / Float64(full)
            print("  d=" + lpad(String(d), 5) + "  share " + fmt(share, 3) + "  uniform " + fmt(uniform, 3)
                  + "  ratio " + fmt(share / uniform, 2))
        if report.mrl_warning:
            print("warning: energy is spread almost evenly across dimensions. This model does not look")
            print("         Matryoshka trained, so truncated rows below will lose recall fast.")
        print("")

    var wide = k * cfg.oversample
    if wide > n - excluded:
        wide = n - excluded

    for di in range(len(dims)):
        var d = dims[di]
        var zpc = 0
        var zpq = 0
        var pc = prefix_normalized(corpus, d, zpc)
        var pq = prefix_normalized(queries, d, zpq)
        var ci8 = List[Int8]()
        var cs = List[Float32]()
        var qi8 = List[Int8]()
        var qs = List[Float32]()
        quantize_i8(pc, ci8, cs)
        quantize_i8(pq, qi8, qs)
        var cbits = pack_signs(pc)
        var qbits = pack_signs(pq)
        var words = words_for(d)

        for enc in range(ENCODING_COUNT):
            var recalls = List[Float64]()
            var top1_hits = 0
            for li in range(len(live)):
                var qi = live[li]
                var me = self_ids[qi]
                var limit = wide if enc == ENC_BIN_RESCORE else k
                var top = TopK(limit)
                for r in range(n):
                    if r == me:
                        continue
                    if enc == ENC_F32:
                        top.offer(r, dot_rows(pq, qi, pc, r, d))
                    elif enc == ENC_I8:
                        top.offer(r, dot_i8(qi8, qs, qi, ci8, cs, r, d))
                    else:
                        top.offer(r, -Float64(hamming(qbits, qi, cbits, r, words)))
                if enc == ENC_BIN_RESCORE:
                    var rescored = TopK(k)
                    for t in range(len(top.ids)):
                        var id = top.ids[t]
                        rescored.offer(id, dot_rows(fq, qi, fc, id, full))
                    top = rescored^
                var truth = List[Float64]()
                for t in range(len(top.ids)):
                    truth.append(exact_dot_rows(fq, qi, fc, top.ids[t], full))
                var hits = tie_aware_hits(truth, gt_kth[li], k)
                recalls.append(Float64(hits) / Float64(k))
                if len(truth) > 0 and truth[0] >= gt_top1[li] - TIE_EPS:
                    top1_hits += 1

            var m = len(recalls)
            var recall_total: Float64 = 0.0
            for i in range(m):
                recall_total += recalls[i]
            var mean = recall_total / Float64(m)
            var var_acc: Float64 = 0.0
            for i in range(m):
                var dv = recalls[i] - mean
                var_acc += dv * dv
            var se: Float64 = 0.0
            if m > 1:
                se = sqrt(var_acc / Float64(m - 1)) / sqrt(Float64(m))
            var lcb = mean - Z_ONE_SIDED_95 * se
            if lcb < 0.0:
                lcb = 0.0
            shell_sort(recalls)
            var p10 = recalls[Int(0.1 * Float64(m - 1))]
            var hb = hot_bytes_per_vector(d, enc)
            var ok = lcb >= cfg.target and p10 >= cfg.floor

            report.cfg_dim.append(d)
            report.cfg_enc.append(enc)
            report.mean.append(mean)
            report.lcb.append(lcb)
            report.p10.append(p10)
            report.top1.append(Float64(top1_hits) / Float64(m))
            report.hot_bytes.append(hb)
            report.passes.append(ok)

    # Cheapest passing config wins. Ties go to fewer dimensions (less compute
    # per comparison), then to the simpler encoding.
    for i in range(len(report.cfg_dim)):
        if report.passes[i]:
            var c = report.chosen
            if (
                c == -1
                or report.hot_bytes[i] < report.hot_bytes[c]
                or (report.hot_bytes[i] == report.hot_bytes[c] and report.cfg_dim[i] < report.cfg_dim[c])
            ):
                report.chosen = i
        var b = report.best_effort
        if b == -1 or report.lcb[i] > report.lcb[b] or (report.lcb[i] == report.lcb[b] and report.hot_bytes[i] < report.hot_bytes[b]):
            report.best_effort = i

    if cfg.verbose:
        print_report(report, n, full, k, cfg.oversample)
    return report^


fn print_report(report: Report, n: Int, full: Int, k: Int, oversample: Int):
    print(rpad("dims", 6) + rpad("encoding", 16) + lpad("bytes/vec", 10) + lpad("index", 12)
          + lpad("recall@" + String(k), 11) + lpad("LCB95", 8) + lpad("p10", 7) + lpad("top1", 7) + "  verdict")
    for i in range(len(report.cfg_dim)):
        var verdict = String("-")
        if report.passes[i]:
            verdict = String("pass")
        if i == report.chosen:
            verdict = String("PICK")
        print(rpad(String(report.cfg_dim[i]), 6) + rpad(encoding_name(report.cfg_enc[i]), 16)
              + lpad(String(report.hot_bytes[i]), 10) + lpad(human_bytes(report.hot_bytes[i] * n), 12)
              + lpad(fmt(report.mean[i], 4), 11) + lpad(fmt(report.lcb[i], 4), 8)
              + lpad(fmt(report.p10[i], 2), 7) + lpad(fmt(report.top1[i], 3), 7) + "  " + verdict)
    print("")
    print("binary+rescore keeps " + String(4 * full) + " bytes/vec of float32 on a cold tier and reads "
          + String(k * oversample) + " of them per query")
    var c = report.chosen
    if c != -1:
        print("RECOMMEND dim=" + String(report.cfg_dim[c]) + " encoding=" + encoding_name(report.cfg_enc[c])
              + " bytes_per_vector=" + String(report.hot_bytes[c]) + " recall=" + fmt(report.mean[c], 4)
              + " lcb=" + fmt(report.lcb[c], 4) + " p10=" + fmt(report.p10[c], 2)
              + " saving=" + fmt(1.0 - Float64(report.hot_bytes[c]) / Float64(4 * full), 3))
    else:
        var b = report.best_effort
        print("NO_CONFIG_MEETS_TARGET best dim=" + String(report.cfg_dim[b]) + " encoding="
              + encoding_name(report.cfg_enc[b]) + " lcb=" + fmt(report.lcb[b], 4) + " p10=" + fmt(report.p10[b], 2))


# ---------------------------------------------------------------------------
# Deterministic synthetic data for the self test. splitmix64 plus Box Muller.
# ---------------------------------------------------------------------------


struct Rng:
    var state: UInt64

    fn __init__(out self, seed: UInt64):
        self.state = seed

    fn next_u64(mut self) -> UInt64:
        self.state += UInt64(0x9E3779B97F4A7C15)
        var z = self.state
        z = (z ^ (z >> 30)) * UInt64(0xBF58476D1CE4E5B9)
        z = (z ^ (z >> 27)) * UInt64(0x94D049BB133111EB)
        return z ^ (z >> 31)

    fn uniform(mut self) -> Float64:
        return (self.next_u64() >> 11).cast[DType.float64]() * (1.0 / 9007199254740992.0)

    fn gauss(mut self) -> Float64:
        var u1 = self.uniform()
        if u1 < 1.0e-300:
            u1 = 1.0e-300
        var u2 = self.uniform()
        return sqrt(-2.0 * log(u1)) * cos(6.283185307179586 * u2)


fn synthetic(rows: Int, dim: Int, clusters: Int, matryoshka: Bool, seed: UInt64) -> Matrix:
    # Clustered embeddings. With matryoshka=True the per dimension spread decays
    # with index, which is the shape an MRL trained model produces. With False
    # every dimension carries the same weight.
    var rng = Rng(seed)
    var sigma = List[Float64]()
    for c in range(dim):
        sigma.append(1.0 / sqrt(1.0 + Float64(c) / 4.0) if matryoshka else 1.0)
    var centers = List[Float64]()
    for _ in range(clusters):
        for c in range(dim):
            centers.append(rng.gauss() * sigma[c])
    var m = Matrix(rows, dim)
    for r in range(rows):
        var pick = Int(rng.next_u64() % UInt64(clusters))
        for c in range(dim):
            m.data[r * dim + c] = Float32(centers[pick * dim + c] + 0.7 * rng.gauss() * sigma[c])
    return m^


fn expect(cond: Bool, message: String) raises:
    if not cond:
        raise Error("self check failed: " + message)


fn self_test() raises:
    expect(popcount64(UInt64(0)) == 0, "popcount of zero")
    expect(popcount64(~UInt64(0)) == 64, "popcount of all ones")
    expect(popcount64(UInt64(0xF0F0F0F0F0F0F0F0)) == 32, "popcount of alternating nibbles")
    print("ok  popcount")

    var t = TopK(2)
    t.offer(1, 0.5)
    t.offer(3, 0.9)
    t.offer(2, 0.9)
    t.offer(4, 0.1)
    expect(len(t.ids) == 2 and t.ids[0] == 2 and t.ids[1] == 3, "top k must order ties by lower id")
    print("ok  deterministic top k")

    var truth = List[Float64]()
    truth.append(0.9)
    truth.append(0.8)
    truth.append(0.8)
    truth.append(0.7)
    expect(tie_aware_hits(truth, 0.8, 4) == 3, "tie aware hits must count equal scores at the boundary")
    print("ok  tie aware recall")

    expect(fmt(0.98765, 3) == "0.988" and fmt(1.0, 2) == "1.00" and fmt(0.05, 2) == "0.05", "fixed point formatting")
    var dims = List[Int]()
    dims.append(512)
    dims.append(64)
    dims.append(64)
    dims.append(0)
    var cleaned = clean_dims(dims, 256)
    expect(len(cleaned) == 2 and cleaned[0] == 64 and cleaned[1] == 256, "dimension list cleanup")
    print("ok  helpers")

    var corpus = synthetic(1500, 256, 30, True, 7)
    var ids = List[Int]()
    var queries = holdout_queries(corpus, 150, ids)
    var cfg = PlanConfig()
    cfg.verbose = False
    var r = plan(corpus, queries, ids, cfg)
    var full_f32 = r.find(256, ENC_F32)
    # float32 accumulation can reorder neighbours whose float64 scores differ by
    # less than float32 rounding, so allow a hair below a perfect 1.0.
    expect(r.mean[full_f32] >= 0.998, "full dimension float32 must reproduce ground truth")
    expect(r.mean[r.find(256, ENC_I8)] >= 0.9, "int8 at full dimension should keep recall above 0.9")
    for d in range(len(r.cfg_dim)):
        if r.cfg_enc[d] == ENC_BIN:
            var resc = r.find(r.cfg_dim[d], ENC_BIN_RESCORE)
            expect(r.mean[resc] >= r.mean[d], "rescoring a superset can never lower recall")
    expect(not r.mrl_warning, "a Matryoshka shaped corpus must not trigger the warning")
    print("ok  planner invariants on Matryoshka shaped data")

    var flat = synthetic(800, 128, 20, False, 11)
    var fids = List[Int]()
    var fq = holdout_queries(flat, 60, fids)
    var fr = plan(flat, fq, fids, cfg)
    expect(fr.mrl_warning, "an evenly spread corpus must trigger the Matryoshka warning")
    print("ok  non Matryoshka model detected")

    var tiny = synthetic(5, 8, 2, True, 3)
    var tids = List[Int]()
    var tq = holdout_queries(tiny, 2, tids)
    var bad = PlanConfig()
    bad.verbose = False
    bad.k = 5
    var raised = False
    try:
        _ = plan(tiny, tq, tids, bad)
    except:
        raised = True
    expect(raised, "k larger than the searchable corpus must be rejected")
    print("ok  input validation")
    print("")


fn usage():
    print("usage: mojo run MatryoshkaDimensionPlanner.mojo [options]")
    print("  --corpus PATH      CSV, one embedding per line, dims in model order")
    print("  --queries PATH     optional CSV of real queries; default is a holdout sample of the corpus")
    print("  --holdout N        holdout query count when --queries is absent (default " + String(DEFAULT_HOLDOUT) + ")")
    print("  --k N              neighbours per query (default " + String(DEFAULT_K) + ")")
    print("  --target X         required one sided 95% lower bound on recall@k (default " + fmt(DEFAULT_TARGET, 2) + ")")
    print("  --floor X          required 10th percentile per query recall (default " + fmt(DEFAULT_FLOOR, 2) + ")")
    print("  --dims a,b,c       candidate prefix sizes (default powers of two from 32 plus full)")
    print("  --oversample N     binary candidates per wanted result before rescoring (default " + String(DEFAULT_OVERSAMPLE) + ")")
    print("  --self-test        run the built in checks and a synthetic demo")
    print("exit codes: 0 recommendation found, 1 input error, 2 nothing meets the target")


fn run_cli() raises -> Int:
    var args = argv()
    var corpus_path = String("")
    var query_path = String("")
    var holdout = DEFAULT_HOLDOUT
    var cfg = PlanConfig()
    var want_self_test = len(args) <= 1
    var i = 1
    while i < len(args):
        var a = String(args[i])
        if a == "--self-test":
            want_self_test = True
            i += 1
            continue
        if a == "--help" or a == "-h":
            usage()
            return EXIT_OK
        if i + 1 >= len(args):
            raise Error("missing value after " + a)
        var v = String(args[i + 1])
        if a == "--corpus":
            corpus_path = v
        elif a == "--queries":
            query_path = v
        elif a == "--holdout":
            holdout = atol(v)
        elif a == "--k":
            cfg.k = atol(v)
        elif a == "--target":
            cfg.target = atof(v)
        elif a == "--floor":
            cfg.floor = atof(v)
        elif a == "--oversample":
            cfg.oversample = atol(v)
        elif a == "--dims":
            var parts = v.split(",")
            for p in range(len(parts)):
                var s = String(parts[p].strip())
                if len(s) > 0:
                    cfg.dims.append(atol(s))
        else:
            raise Error("unknown option " + a)
        i += 2

    if want_self_test and len(corpus_path) == 0:
        self_test()
        print("demo: synthetic Matryoshka shaped corpus, 3000 x 384")
        var demo = synthetic(3000, 384, 48, True, 42)
        var ids = List[Int]()
        var q = holdout_queries(demo, 200, ids)
        _ = plan(demo, q, ids, cfg)
        print("")
        print("all self checks passed")
        return EXIT_OK

    if len(corpus_path) == 0:
        usage()
        return EXIT_INPUT_ERROR
    if holdout < 1:
        raise Error("--holdout must be at least 1")

    var corpus = load_csv(corpus_path)
    var self_ids = List[Int]()
    if len(query_path) > 0:
        var queries = load_csv(query_path)
        for _ in range(queries.rows):
            self_ids.append(NO_SELF)
        var report = plan(corpus, queries, self_ids, cfg)
        return EXIT_OK if report.chosen != -1 else EXIT_NO_CONFIG
    var sample = holdout_queries(corpus, holdout, self_ids)
    var report2 = plan(corpus, sample, self_ids, cfg)
    return EXIT_OK if report2.chosen != -1 else EXIT_NO_CONFIG


fn main():
    try:
        var code = run_cli()
        if code != EXIT_OK:
            exit(code)
    except e:
        print("error: " + String(e))
        exit(EXIT_INPUT_ERROR)
