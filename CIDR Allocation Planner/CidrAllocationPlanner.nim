import std/[algorithm, bitops, json, os, parseopt, sequtils, sets, strutils, tables]

const
  Version = "1.0.0"
  ExitClean = 0
  ExitConflicts = 1
  ExitUnplaceable = 2
  ExitUsage = 64
  ExitNoInput = 66
  DefaultWarnUtil = 90.0

type
  U128 = object
    hi, lo: uint64

  Blk = object
    bits: int
    start: U128
    prefix: int

  Kind = enum
    kPool = "pool"
    kUsed = "used"
    kReserve = "reserve"
    kRequest = "request"

  Entry = object
    kind: Kind
    name: string
    line: int
    blk: Blk
    hasBlk: bool
    parentName: string
    parent: int
    isolated: bool
    soft: bool
    reqPrefix: int
    reqHosts: int64
    count: int

  Cloud = enum
    cNone = "none"
    cAws = "aws"
    cAzure = "azure"
    cGcp = "gcp"

  Strategy = enum
    sBestFit = "bestfit"
    sLowest = "lowest"

  Finding = object
    code: string
    line: int
    message: string
    names: seq[string]

  Placement = object
    name: string
    request: string
    pool: string
    poolIdx: int
    blk: Blk
    fromBlk: Blk
    line: int

  Unplaced = object
    name: string
    request: string
    pool: string
    prefix: int
    reason: string
    line: int

  PoolReport = object
    name: string
    blk: Blk
    size, free: U128
    largest: int
    freeBlocks: int
    utilization: float
    fragmentation: float
    capacity: seq[(int, U128)]

  Options = object
    path: string
    json: bool
    emit: bool
    normalize: bool
    wellKnown: bool
    strategy: Strategy
    cloud: Cloud
    capacity: seq[int]
    warnUtil: float

  State = object
    opts: Options
    entries: seq[Entry]
    byName: Table[string, int]
    requestNames: Table[string, int]
    parseErrors: seq[Finding]
    conflicts: seq[Finding]
    warnings: seq[Finding]
    placements: seq[Placement]
    satisfied: seq[Placement]
    unplaced: seq[Unplaced]
    reports: seq[PoolReport]
    freeCache: Table[int, seq[Blk]]

  UsageError = object of CatchableError

const MaxU128 = U128(hi: high(uint64), lo: high(uint64))

proc u(x: uint64): U128 = U128(hi: 0, lo: x)

proc `==`(a, b: U128): bool = a.hi == b.hi and a.lo == b.lo
proc `<`(a, b: U128): bool = a.hi < b.hi or (a.hi == b.hi and a.lo < b.lo)
proc `<=`(a, b: U128): bool = not (b < a)

proc `+`(a, b: U128): U128 =
  result.lo = a.lo + b.lo
  result.hi = a.hi + b.hi + (if result.lo < a.lo: 1'u64 else: 0'u64)

proc `-`(a, b: U128): U128 =
  result.lo = a.lo - b.lo
  result.hi = a.hi - b.hi - (if a.lo < b.lo: 1'u64 else: 0'u64)

proc `and`(a, b: U128): U128 = U128(hi: a.hi and b.hi, lo: a.lo and b.lo)
proc `not`(a: U128): U128 = U128(hi: not a.hi, lo: not a.lo)
proc isZero(a: U128): bool = a.hi == 0 and a.lo == 0

proc pow2(k: int): U128 =
  ## 2^k for k in 0..127. Callers never ask for 2^128.
  if k < 64: U128(hi: 0, lo: 1'u64 shl k) else: U128(hi: 1'u64 shl (k - 64), lo: 0)

proc lowMask(k: int): U128 =
  ## The k lowest bits set, k in 0..128.
  if k >= 128: MaxU128 elif k == 0: u(0) else: pow2(k) - u(1)

proc satAdd(a, b: U128): U128 =
  result = a + b
  if result < a: result = MaxU128

proc ctz(a: U128): int =
  if a.lo != 0: countTrailingZeroBits(a.lo)
  elif a.hi != 0: 64 + countTrailingZeroBits(a.hi)
  else: 128

proc toFloat(a: U128): float = a.hi.float * 18446744073709551616.0 + a.lo.float

proc divmod10(a: U128): (U128, int) =
  var limbs = [a.hi shr 32, a.hi and 0xffffffff'u64, a.lo shr 32, a.lo and 0xffffffff'u64]
  var rem = 0'u64
  for i in 0 .. 3:
    let cur = (rem shl 32) or limbs[i]
    limbs[i] = cur div 10
    rem = cur mod 10
  (U128(hi: (limbs[0] shl 32) or limbs[1], lo: (limbs[2] shl 32) or limbs[3]), rem.int)

proc `$`(a: U128): string =
  if a.isZero: return "0"
  var x = a
  while not x.isZero:
    let (q, r) = divmod10(x)
    result.add char(ord('0') + r)
    x = q
  result.reverse()

# Blocks

proc size(b: Blk): U128 = pow2(b.bits - b.prefix)
proc last(b: Blk): U128 = b.start + lowMask(b.bits - b.prefix)

proc contains(a, b: Blk): bool =
  ## True when b sits inside a (equal counts).
  a.bits == b.bits and a.prefix <= b.prefix and
    (b.start and not lowMask(a.bits - a.prefix)) == a.start

proc overlaps(a, b: Blk): bool = a.contains(b) or b.contains(a)
proc sameRange(a, b: Blk): bool = a.bits == b.bits and a.prefix == b.prefix and a.start == b.start

proc cmpBlk(a, b: Blk): int =
  if a.bits != b.bits: return cmp(a.bits, b.bits)
  if a.start < b.start: return -1
  if b.start < a.start: return 1
  cmp(a.prefix, b.prefix)

proc fmtV4(a: U128): string =
  let x = a.lo
  $((x shr 24) and 255) & "." & $((x shr 16) and 255) & "." & $((x shr 8) and 255) & "." & $(x and 255)

proc fmtV6(a: U128): string =
  ## RFC 5952: lowercase, no leading zeros, longest run of two or more zero groups becomes "::".
  ## IPv4 mapped addresses keep the dotted tail, as section 5 recommends.
  if a.hi == 0 and (a.lo shr 32) == 0xffff'u64:
    return "::ffff:" & fmtV4(u(a.lo and 0xffffffff'u64))
  var g: array[8, uint64]
  for i in 0 .. 3:
    g[i] = (a.hi shr (48 - 16 * i)) and 0xffff'u64
    g[i + 4] = (a.lo shr (48 - 16 * i)) and 0xffff'u64
  var bestStart, bestLen = -1
  var i = 0
  while i < 8:
    if g[i] == 0:
      var j = i
      while j < 8 and g[j] == 0: inc j
      if j - i > bestLen and j - i >= 2:
        bestStart = i
        bestLen = j - i
      i = j
    else:
      inc i
  if bestLen < 2: bestStart = -1
  var parts: seq[string]
  i = 0
  while i < 8:
    if i == bestStart:
      if i == 0: parts.add ""
      parts.add ""
      i += bestLen
      if i == 8: parts.add ""
      continue
    parts.add toHex(g[i]).strip(trailing = false, chars = {'0'}).toLowerAscii
    if parts[^1].len == 0: parts[^1] = "0"
    inc i
  parts.join(":")

proc `$`(b: Blk): string =
  (if b.bits == 32: fmtV4(b.start) else: fmtV6(b.start)) & "/" & $b.prefix

# Parsing addresses

proc parseV4(s: string, ok: var bool): uint64 =
  ok = false
  let parts = s.split('.')
  if parts.len != 4: return
  for p in parts:
    if p.len == 0 or p.len > 3: return
    for c in p:
      if c notin Digits: return
    if p.len > 1 and p[0] == '0': return   # "010" is octal to some parsers, decimal to others
    let v = parseInt(p)
    if v > 255: return
    result = (result shl 8) or v.uint64
  ok = true

proc parseV6Groups(part: string, groups: var seq[uint64], allowV4Tail: bool): bool =
  if part.len == 0: return true
  let pieces = part.split(':')
  for idx, p in pieces:
    if allowV4Tail and idx == pieces.high and '.' in p:
      var ok: bool
      let v = parseV4(p, ok)
      if not ok: return false
      groups.add (v shr 16) and 0xffff'u64
      groups.add v and 0xffff'u64
      continue
    if p.len == 0 or p.len > 4: return false
    for c in p:
      if c notin HexDigits: return false
    groups.add parseHexInt(p).uint64
  true

proc parseV6(s: string, ok: var bool): U128 =
  ok = false
  if s.len < 2 or '%' in s: return
  let dbl = s.count("::")
  if dbl > 1: return
  var head, tail: seq[uint64]
  if dbl == 1:
    let at = s.find("::")
    let h = s[0 ..< at]
    let t = s[at + 2 .. ^1]
    if not parseV6Groups(h, head, false): return
    if not parseV6Groups(t, tail, true): return
    if head.len + tail.len > 7: return
  else:
    if not parseV6Groups(s, head, true): return
    if head.len != 8: return
  var g: array[8, uint64]
  for i, v in head: g[i] = v
  for i, v in tail: g[8 - tail.len + i] = v
  for i in 0 .. 3:
    result.hi = (result.hi shl 16) or g[i]
    result.lo = (result.lo shl 16) or g[i + 4]
  ok = true

proc parseCidr(s: string, normalize: bool, err, note: var string): Blk =
  err = ""
  note = ""
  let slash = s.find('/')
  if slash < 0:
    err = "missing prefix length in '" & s & "'"
    return
  let a = s[0 ..< slash]
  let p = s[slash + 1 .. ^1]
  if p.len == 0 or p.len > 3 or not p.allCharsInSet(Digits):
    err = "bad prefix length in '" & s & "'"
    return
  let prefix = parseInt(p)
  var ok: bool
  if ':' in a:
    result = Blk(bits: 128, start: parseV6(a, ok), prefix: prefix)
    if not ok:
      err = "bad IPv6 address in '" & s & "'"
      return
    if prefix < 1 or prefix > 128:
      err = "IPv6 prefix must be /1 to /128 in '" & s & "'"
      return
  else:
    result = Blk(bits: 32, start: u(parseV4(a, ok)), prefix: prefix)
    if not ok:
      err = "bad IPv4 address in '" & s & "' (four decimal octets, no leading zeros)"
      return
    if prefix > 32:
      err = "IPv4 prefix must be /0 to /32 in '" & s & "'"
      return
  let host = result.start and lowMask(result.bits - prefix)
  if not host.isZero:
    let fixed = Blk(bits: result.bits, start: result.start and not lowMask(result.bits - prefix), prefix: prefix)
    if normalize:
      note = "'" & s & "' has host bits set, read as " & $fixed
      result = fixed
    else:
      err = "'" & s & "' has host bits set. Did you mean " & $fixed &
        "? Pass --normalize to accept it that way"

# Cloud rules

proc reservedPerSubnet(bits, prefix: int, cloud: Cloud): int =
  case cloud
  of cAws, cAzure: (if bits == 32: 5 else: 0)
  of cGcp: (if bits == 32: 4 else: 0)
  of cNone: (if bits == 32 and prefix <= 30: 2 else: 0)

proc prefixForHosts(bits: int, hosts: int64, cloud: Cloud): int =
  ## Smallest block whose usable addresses cover hosts. -1 when nothing fits.
  for p in countdown(bits, 0):
    if bits == 128 and p == 0: break
    let span = bits - p
    if span >= 62: return p
    let usable = (1'i64 shl span) - reservedPerSubnet(bits, p, cloud).int64
    if usable >= hosts: return p
  -1

proc cloudPrefixWarning(bits, prefix: int, cloud: Cloud): string =
  if bits != 32: return ""
  case cloud
  of cAws:
    if prefix < 16 or prefix > 28: return "AWS only accepts IPv4 VPC and subnet blocks from /16 to /28"
  of cAzure:
    if prefix > 29: return "Azure subnets cannot be smaller than /29"
  of cGcp:
    if prefix > 29 or prefix < 8: return "GCP subnet ranges must be between /8 and /29"
  of cNone: discard
  ""

# Inventory parsing

const WellKnown = [
  ("wk-docker-bridge", "172.17.0.0/16"),
  ("wk-docker-pools", "172.16.0.0/12"),
  ("wk-docker-pools-192", "192.168.0.0/16"),
  ("wk-k8s-services", "10.96.0.0/12"),
  ("wk-flannel-pods", "10.244.0.0/16"),
  ("wk-cgnat", "100.64.0.0/10"),
  ("wk-link-local", "169.254.0.0/16"),
]

proc validName(s: string): bool =
  s.len > 0 and s.len <= 128 and s.allCharsInSet(Letters + Digits + {'.', '_', '-'})

proc perr(st: var State, line: int, msg: string) =
  st.parseErrors.add Finding(code: "parse", line: line, message: msg)

proc addEntry(st: var State, e: Entry) =
  ## Requests live in their own namespace so that a satisfied request and the
  ## used line it produced can share a name. That is what makes reruns idempotent.
  if e.kind == kRequest:
    if e.name in st.requestNames:
      st.perr(e.line, "request '" & e.name & "' already defined on line " & $st.requestNames[e.name])
      return
    st.requestNames[e.name] = e.line
    st.entries.add e
    return
  if e.name in st.byName:
    st.perr(e.line, "name '" & e.name & "' already used on line " & $st.entries[st.byName[e.name]].line)
    return
  st.byName[e.name] = st.entries.len
  st.entries.add e

proc parseLine(st: var State, raw: string, lineNo: int) =
  var line = raw
  let hash = line.find('#')
  if hash >= 0: line = line[0 ..< hash]
  let toks = line.splitWhitespace()
  if toks.len == 0: return
  var e = Entry(line: lineNo, parent: -1, reqPrefix: -1, reqHosts: -1, count: 1)
  case toks[0].toLowerAscii
  of "pool": e.kind = kPool
  of "used": e.kind = kUsed
  of "reserve": e.kind = kReserve
  of "request": e.kind = kRequest
  else:
    st.perr(lineNo, "unknown kind '" & toks[0] & "', expected pool, used, reserve or request")
    return
  if toks.len < 3:
    st.perr(lineNo, "expected: " & $e.kind & " NAME " & (if e.kind == kRequest: "/PREFIX|hosts=N in=POOL" else: "CIDR"))
    return
  e.name = toks[1]
  if not validName(e.name):
    st.perr(lineNo, "bad name '" & e.name & "', use letters, digits, dot, underscore or hyphen")
    return
  var i = 2
  if e.kind != kRequest:
    var err, note: string
    e.blk = parseCidr(toks[2], st.opts.normalize, err, note)
    if err.len > 0:
      st.perr(lineNo, err)
      return
    if note.len > 0: st.warnings.add Finding(code: "normalized", line: lineNo, message: note, names: @[e.name])
    e.hasBlk = true
    i = 3
  while i < toks.len:
    let t = toks[i]
    inc i
    let eq = t.find('=')
    let key = if eq >= 0: t[0 ..< eq].toLowerAscii else: t.toLowerAscii
    let val = if eq >= 0: t[eq + 1 .. ^1] else: ""
    if e.kind == kRequest and t.startsWith("/"):
      if t.len < 2 or t.len > 4 or not t[1 .. ^1].allCharsInSet(Digits):
        st.perr(lineNo, "bad size '" & t & "'")
        return
      e.reqPrefix = parseInt(t[1 .. ^1])
      continue
    case key
    of "in":
      if e.kind == kReserve:
        st.perr(lineNo, "reserve blocks apply everywhere and take no in=")
        return
      if not validName(val):
        st.perr(lineNo, "bad pool name in '" & t & "'")
        return
      e.parentName = val
    of "hosts":
      if e.kind != kRequest or val.len == 0 or val.len > 18 or not val.allCharsInSet(Digits):
        st.perr(lineNo, "hosts= takes a whole number and only belongs on a request")
        return
      e.reqHosts = parseBiggestInt(val)
      if e.reqHosts < 1:
        st.perr(lineNo, "hosts= must be at least 1")
        return
    of "count":
      if e.kind != kRequest or val.len == 0 or val.len > 5 or not val.allCharsInSet(Digits):
        st.perr(lineNo, "count= takes a number up to 99999 and only belongs on a request")
        return
      e.count = parseInt(val)
      if e.count < 1:
        st.perr(lineNo, "count= must be at least 1")
        return
    of "isolated":
      if e.kind != kPool or eq >= 0:
        st.perr(lineNo, "isolated is a bare flag for pools")
        return
      e.isolated = true
    of "soft":
      if e.kind != kReserve or eq >= 0:
        st.perr(lineNo, "soft is a bare flag for reserve lines")
        return
      e.soft = true
    else:
      st.perr(lineNo, "unknown option '" & t & "'")
      return
  if e.kind == kRequest:
    if e.parentName.len == 0:
      st.perr(lineNo, "request '" & e.name & "' needs in=POOL")
      return
    if (e.reqPrefix < 0) == (e.reqHosts < 0):
      st.perr(lineNo, "request '" & e.name & "' needs exactly one of /PREFIX or hosts=N")
      return
  st.addEntry e

proc loadInventory(st: var State, text: string) =
  var lineNo = 0
  for raw in text.splitLines():
    inc lineNo
    var l = raw
    if lineNo == 1 and l.startsWith("\xEF\xBB\xBF"): l = l[3 .. ^1]
    st.parseLine(l, lineNo)
  if st.opts.wellKnown:
    for (n, c) in WellKnown:
      if n in st.byName: continue
      var err, note: string
      let b = parseCidr(c, false, err, note)
      st.addEntry Entry(kind: kReserve, name: n, line: 0, blk: b, hasBlk: true, soft: true,
                        parent: -1, reqPrefix: -1, reqHosts: -1, count: 1)

# Audit

proc conflict(st: var State, code: string, line: int, msg: string, names: varargs[string]) =
  st.conflicts.add Finding(code: code, line: line, message: msg, names: @names)

proc warn(st: var State, code: string, line: int, msg: string, names: varargs[string]) =
  st.warnings.add Finding(code: code, line: line, message: msg, names: @names)

proc label(e: Entry): string = $e.kind & " " & e.name & " " & $e.blk

proc ancestors(st: State, idx: int): HashSet[int] =
  var cur = st.entries[idx].parent
  while cur >= 0 and cur notin result:
    result.incl cur
    cur = st.entries[cur].parent

proc inferParent(st: State, i: int): int =
  ## Smallest pool that holds entry i. A pool never infers an identical pool
  ## as its parent, otherwise two equal pools would point at each other.
  let e = st.entries[i]
  result = -1
  for j in 0 .. st.entries.high:
    if j == i: continue
    let c = st.entries[j]
    if c.kind != kPool or not c.blk.contains(e.blk): continue
    if e.kind == kPool and c.blk.sameRange(e.blk): continue
    if result < 0 or c.blk.prefix > st.entries[result].blk.prefix: result = j

proc explicitParent(st: var State, i: int): int =
  ## Validates in=POOL. Returns -1 after reporting why it cannot be used.
  let e = st.entries[i]
  result = -1
  if e.parentName notin st.byName:
    st.conflict("unknown-pool", e.line, e.name & " names in=" & e.parentName & " but no such pool exists", e.name)
    return
  let p = st.byName[e.parentName]
  let pe = st.entries[p]
  if pe.kind != kPool:
    st.conflict("not-a-pool", e.line, e.name & " names in=" & pe.name & " which is a " & $pe.kind & " line, not a pool", e.name, pe.name)
  elif p == i:
    st.conflict("self-parent", e.line, e.name & " names itself as its pool", e.name)
  elif pe.blk.bits != e.blk.bits:
    st.conflict("family", e.line, e.label & " cannot live in " & pe.label & ", the address families differ", e.name, pe.name)
  elif not pe.blk.contains(e.blk):
    st.conflict("outside-pool", e.line, e.label & " is not inside its pool " & pe.label, e.name, pe.name)
  else:
    result = p

proc resolveParents(st: var State) =
  for i in 0 .. st.entries.high:
    let e = st.entries[i]
    if e.kind notin {kPool, kUsed}: continue
    var p = -1
    if e.parentName.len > 0:
      p = st.explicitParent(i)
      # A broken in= is already a conflict. Fall back to where the block really
      # sits so the rest of the audit does not pile on a second, noisier error.
      if p < 0: p = st.inferParent(i)
    else:
      p = st.inferParent(i)
      if p < 0 and e.kind == kUsed:
        st.warn("orphan", e.line, e.label & " is not inside any pool, so new requests will only avoid it if it overlaps their pool", e.name)
    st.entries[i].parent = p
  # explicit chains that loop through identical ranges
  for i in 0 .. st.entries.high:
    var seen = initHashSet[int]()
    var cur = i
    while cur >= 0:
      if cur in seen:
        st.conflict("cycle", st.entries[i].line, st.entries[i].name & " has a pool chain that loops back on itself", st.entries[i].name)
        st.entries[i].parent = -1
        break
      seen.incl cur
      cur = st.entries[cur].parent

proc checkSiblings(st: var State) =
  var groups = initTable[int, seq[int]]()
  for i, e in st.entries:
    if e.kind in {kPool, kUsed}:
      groups.mgetOrPut(e.parent, @[]).add i
  var parents = toSeq(groups.keys)
  parents.sort()
  for p in parents:
    var kids = groups[p]
    let ents = st.entries
    kids.sort(proc (a, b: int): int =
      result = cmpBlk(ents[a].blk, ents[b].blk)
      if result == 0: result = cmp(ents[a].line, ents[b].line))
    var open = -1
    for k in kids:
      let e = st.entries[k]
      if open >= 0 and st.entries[open].blk.bits == e.blk.bits and st.entries[open].blk.overlaps(e.blk):
        let o = st.entries[open]
        if p < 0 and o.kind == kPool and e.kind == kPool and o.isolated and e.isolated:
          continue
        let scope = if p >= 0: " (both in pool " & st.entries[p].name & ")" else: " (both top level)"
        if o.blk.sameRange(e.blk):
          st.conflict("duplicate", e.line, e.label & " is the same range as " & o.label & scope, o.name, e.name)
        elif o.kind == kUsed:
          st.conflict("nested-in-used", e.line, e.label & " sits inside " & o.label & scope &
            ". If " & o.name & " is subdivided, declare it as a pool", o.name, e.name)
        else:
          st.conflict("overlap", e.line, e.label & " overlaps " & o.label & scope &
            ". Give it in=" & o.name & " if it really belongs inside", o.name, e.name)
        continue
      open = k

proc checkReserves(st: var State) =
  for r in st.entries:
    if r.kind != kReserve: continue
    for e in st.entries:
      if e.kind notin {kPool, kUsed} or e.blk.bits != r.blk.bits or not e.blk.overlaps(r.blk): continue
      if e.kind == kUsed:
        let msg = e.label & " overlaps reserved " & r.name & " " & $r.blk
        if r.soft: st.warn("soft-reserve", e.line, msg, e.name, r.name)
        else: st.conflict("reserved", e.line, msg, e.name, r.name)
      elif r.blk.contains(e.blk):
        st.warn("pool-blocked", e.line, e.label & " is entirely covered by reserved " & r.name & " " & $r.blk &
          ", nothing can be allocated from it", e.name, r.name)

# Planning

proc rangeToBlocks(s, e: U128, bits: int, outp: var seq[Blk]) =
  var cur = s
  while cur <= e:
    var k = min(ctz(cur), bits)
    if bits == 128 and k == 128: k = 127
    while k > 0 and lowMask(k) > e - cur: dec k
    outp.add Blk(bits: bits, start: cur, prefix: bits - k)
    let nxt = cur + pow2(k)
    if nxt <= cur or (bits == 32 and nxt.lo > 0xffffffff'u64): break
    cur = nxt

proc root(st: State, idx: int): int =
  ## Topmost pool above idx, guarding against loops.
  result = idx
  var seen = initHashSet[int]()
  while st.entries[result].parent >= 0 and result notin seen:
    seen.incl result
    result = st.entries[result].parent

proc separateDomains(st: State, a, b: int): bool =
  ## Blocks under two different isolated top level pools live in separate
  ## routing domains and never compete for space.
  let ra = st.root(a)
  let rb = st.root(b)
  ra != rb and st.entries[ra].kind == kPool and st.entries[rb].kind == kPool and
    st.entries[ra].isolated and st.entries[rb].isolated

proc computeFree(st: State, poolIdx: int): seq[Blk] =
  let pool = st.entries[poolIdx].blk
  let anc = st.ancestors(poolIdx)
  var occ: seq[Blk]
  for i, e in st.entries:
    if i == poolIdx or i in anc or e.kind == kRequest: continue
    if e.kind != kReserve and st.separateDomains(i, poolIdx): continue
    if e.blk.bits != pool.bits or not e.blk.overlaps(pool): continue
    # A wider pool that is not an ancestor is a misdeclared container, already
    # reported by checkSiblings. It hands out nothing by itself, so it must not
    # blank out this pool. A used block or reserve that covers us still does.
    if e.kind == kPool and e.blk.contains(pool) and not e.blk.sameRange(pool): continue
    occ.add(if e.blk.contains(pool): pool else: e.blk)
  for pl in st.placements:
    if st.separateDomains(pl.poolIdx, poolIdx): continue
    if pl.blk.bits == pool.bits and pl.blk.overlaps(pool):
      occ.add(if pl.blk.contains(pool): pool else: pl.blk)
  occ.sort(cmpBlk)
  var cur = pool.start
  var done = false
  for b in occ:
    if done: break
    if cur < b.start: rangeToBlocks(cur, b.start - u(1), pool.bits, result)
    let bl = b.last
    if bl >= cur:
      if bl == pool.last:
        done = true
      else:
        cur = bl + u(1)
  if not done: rangeToBlocks(cur, pool.last, pool.bits, result)

proc freeList(st: var State, poolIdx: int): var seq[Blk] =
  if poolIdx notin st.freeCache: st.freeCache[poolIdx] = st.computeFree(poolIdx)
  st.freeCache[poolIdx]

proc pick(free: seq[Blk], prefix: int, strategy: Strategy): int =
  result = -1
  for i, f in free:
    if f.prefix > prefix: continue
    if result < 0: result = i
    elif strategy == sBestFit:
      let b = free[result]
      if f.prefix > b.prefix or (f.prefix == b.prefix and f.start < b.start): result = i
    elif f.start < free[result].start: result = i

proc largestFree(free: seq[Blk]): int =
  result = -1
  for f in free:
    if result < 0 or f.prefix < result: result = f.prefix

proc plan(st: var State) =
  type Inst = object
    entry: int
    name: string
    prefix: int
    order: int
  var insts: seq[Inst]
  var order = 0
  for i, e in st.entries:
    if e.kind != kRequest: continue
    if e.parentName notin st.byName or st.entries[st.byName[e.parentName]].kind != kPool:
      st.conflict("unknown-pool", e.line, "request " & e.name & " names in=" & e.parentName & " but no such pool exists", e.name)
      continue
    let pool = st.entries[st.byName[e.parentName]]
    var prefix = e.reqPrefix
    if e.reqHosts > 0:
      prefix = prefixForHosts(pool.blk.bits, e.reqHosts, st.opts.cloud)
      if prefix < 0:
        st.unplaced.add Unplaced(name: e.name, request: e.name, pool: pool.name, prefix: -1, line: e.line,
          reason: $e.reqHosts & " hosts does not fit any block size")
        continue
    if prefix > pool.blk.bits or (pool.blk.bits == 128 and prefix < 1):
      st.perr(e.line, "request " & e.name & " asks for /" & $prefix & " which is not valid for " & pool.label)
      continue
    let cw = cloudPrefixWarning(pool.blk.bits, prefix, st.opts.cloud)
    if cw.len > 0: st.warn("cloud-size", e.line, "request " & e.name & " wants /" & $prefix & ". " & cw, e.name)
    for n in 1 .. e.count:
      let nm = if e.count == 1: e.name else: e.name & "-" & $n
      if nm in st.byName:
        let ex = st.entries[st.byName[nm]]
        if ex.kind in {kPool, kUsed} and ex.blk.bits == pool.blk.bits and ex.blk.prefix == prefix and
            ex.parent == st.byName[e.parentName]:
          st.satisfied.add Placement(name: nm, request: e.name, pool: pool.name, poolIdx: ex.parent, blk: ex.blk, fromBlk: ex.blk, line: ex.line)
        else:
          st.conflict("request-mismatch", e.line, "request " & e.name & " wants " & nm & " as /" & $prefix & " in " & pool.name &
            " but line " & $ex.line & " already has " & ex.label & (if ex.parent >= 0: " in " & st.entries[ex.parent].name else: ""), nm)
        continue
      insts.add Inst(entry: i, name: nm, prefix: prefix, order: order)
      inc order
  insts.sort(proc (a, b: Inst): int =
    result = cmp(a.prefix, b.prefix)
    if result == 0: result = cmp(a.order, b.order))
  for inst in insts:
    let e = st.entries[inst.entry]
    let poolIdx = st.byName[e.parentName]
    let pool = st.entries[poolIdx]
    if inst.prefix < pool.blk.prefix:
      st.unplaced.add Unplaced(name: inst.name, request: e.name, pool: pool.name, prefix: inst.prefix, line: e.line,
        reason: "/" & $inst.prefix & " is larger than the pool itself (" & $pool.blk & ")")
      continue
    var free = st.freeList(poolIdx)
    let at = pick(free, inst.prefix, st.opts.strategy)
    if at < 0:
      let lf = largestFree(free)
      st.unplaced.add Unplaced(name: inst.name, request: e.name, pool: pool.name, prefix: inst.prefix, line: e.line,
        reason: if lf < 0: "pool " & pool.name & " has no free space left"
                else: "largest free block in " & pool.name & " is a /" & $lf)
      continue
    let f = free[at]
    let got = Blk(bits: f.bits, start: f.start, prefix: inst.prefix)
    free.delete(at)
    for p in countdown(inst.prefix, f.prefix + 1):
      free.add Blk(bits: f.bits, start: f.start + pow2(f.bits - p), prefix: p)
    free.sort(cmpBlk)
    st.freeCache[poolIdx] = free
    # Only matters on a conflicted inventory: another pool overlapping this one
    # must see the new block too, so drop its cached free list and recompute.
    var stale: seq[int]
    for j in st.freeCache.keys:
      if j != poolIdx and st.entries[j].blk.overlaps(got): stale.add j
    for j in stale: st.freeCache.del j
    st.placements.add Placement(name: inst.name, request: e.name, pool: pool.name, poolIdx: poolIdx, blk: got, fromBlk: f, line: e.line)

proc buildReports(st: var State) =
  for i, e in st.entries:
    if e.kind != kPool: continue
    let free = st.freeList(i)
    var r = PoolReport(name: e.name, blk: e.blk, size: e.blk.size, largest: largestFree(free), freeBlocks: free.len)
    for f in free: r.free = satAdd(r.free, f.size)
    let sz = r.size.toFloat
    r.utilization = if sz > 0: 100.0 * (sz - r.free.toFloat) / sz else: 0.0
    r.fragmentation = if r.free.isZero: 0.0 else: 100.0 * (1.0 - pow2(e.blk.bits - r.largest).toFloat / r.free.toFloat)
    for p in st.opts.capacity:
      if p > e.blk.bits or p < e.blk.prefix: continue
      var n = u(0)
      for f in free:
        if f.prefix <= p: n = satAdd(n, pow2(p - f.prefix))
      r.capacity.add (p, n)
    if r.utilization >= st.opts.warnUtil:
      st.warn("utilization", e.line, "pool " & e.name & " " & $e.blk & " is " & formatFloat(r.utilization, ffDecimal, 1) &
        "% allocated after this plan", e.name)
    st.reports.add r

# Output

proc findingJson(f: Finding): JsonNode =
  %*{"code": f.code, "line": f.line, "message": f.message, "names": f.names}

proc placementJson(p: Placement): JsonNode =
  %*{"name": p.name, "request": p.request, "pool": p.pool, "cidr": $p.blk, "from": $p.fromBlk, "line": p.line}

proc renderJson(st: State, exitCode: int): string =
  var j = newJObject()
  j["tool"] = %"CidrAllocationPlanner"
  j["version"] = %Version
  j["exitCode"] = %exitCode
  j["strategy"] = %($st.opts.strategy)
  j["cloud"] = %($st.opts.cloud)
  j["parseErrors"] = newJArray()
  for f in st.parseErrors: j["parseErrors"].add findingJson(f)
  j["conflicts"] = newJArray()
  for f in st.conflicts: j["conflicts"].add findingJson(f)
  j["warnings"] = newJArray()
  for f in st.warnings: j["warnings"].add findingJson(f)
  j["plan"] = newJArray()
  for p in st.placements: j["plan"].add placementJson(p)
  j["satisfied"] = newJArray()
  for p in st.satisfied: j["satisfied"].add placementJson(p)
  j["unplaceable"] = newJArray()
  for u in st.unplaced:
    j["unplaceable"].add %*{"name": u.name, "request": u.request, "pool": u.pool, "prefix": u.prefix,
                            "reason": u.reason, "line": u.line}
  j["pools"] = newJArray()
  for r in st.reports:
    var cap = newJObject()
    for (p, n) in r.capacity: cap["/" & $p] = %($n)
    j["pools"].add %*{"name": r.name, "cidr": $r.blk, "size": $r.size, "free": $r.free,
                      "largestFree": (if r.largest < 0: "" else: "/" & $r.largest),
                      "freeBlocks": r.freeBlocks, "utilizationPct": r.utilization,
                      "fragmentationPct": r.fragmentation, "capacity": cap}
  j.pretty

proc renderEmit(st: State): string =
  for p in st.placements:
    result.add "used " & p.name & " " & $p.blk & " in=" & p.pool & "\n"

proc renderText(st: State): string =
  var o: seq[string]
  var counts: array[Kind, int]
  for e in st.entries: inc counts[e.kind]
  o.add "CIDR Allocation Planner " & Version & ": " & $counts[kPool] & " pools, " & $counts[kUsed] & " used, " &
    $counts[kReserve] & " reserved, " & $counts[kRequest] & " requests (strategy " & $st.opts.strategy &
    ", cloud " & $st.opts.cloud & ")"
  proc section(title: string, items: seq[Finding]) =
    if items.len == 0: return
    o.add ""
    o.add title & " (" & $items.len & ")"
    for f in items:
      o.add "  " & (if f.line > 0: "line " & alignLeft($f.line, 5) else: "builtin    ") & alignLeft(f.code, 18) & f.message
  section("Parse errors", st.parseErrors)
  section("Conflicts", st.conflicts)
  section("Warnings", st.warnings)
  if st.placements.len > 0:
    o.add ""
    o.add "Plan (" & $st.placements.len & " new)"
    for p in st.placements:
      o.add "  " & alignLeft(p.name, 24) & alignLeft($p.blk, 22) & " in " & p.pool & "  (carved from free " & $p.fromBlk & ")"
  if st.satisfied.len > 0:
    o.add ""
    o.add "Already allocated (" & $st.satisfied.len & ")"
    for p in st.satisfied:
      o.add "  " & alignLeft(p.name, 24) & alignLeft($p.blk, 22) & " in " & p.pool
  if st.unplaced.len > 0:
    o.add ""
    o.add "Unplaceable (" & $st.unplaced.len & ")"
    for u in st.unplaced:
      o.add "  line " & alignLeft($u.line, 5) & alignLeft(u.name, 24) & (if u.prefix >= 0: alignLeft("/" & $u.prefix, 6) else: "      ") & u.reason
  if st.reports.len > 0:
    o.add ""
    o.add "Pools after plan"
    for r in st.reports:
      var line = "  " & alignLeft(r.name, 20) & alignLeft($r.blk, 22) & " used " &
        align(formatFloat(r.utilization, ffDecimal, 1), 5) & "%  free " & $r.free & " addrs in " & $r.freeBlocks &
        " blocks, largest " & (if r.largest < 0: "none" else: "/" & $r.largest) &
        ", fragmentation " & formatFloat(r.fragmentation, ffDecimal, 1) & "%"
      if r.capacity.len > 0:
        var caps: seq[string]
        for (p, n) in r.capacity: caps.add $n & " x /" & $p
        line.add "\n" & repeat(' ', 44) & "still fits: " & caps.join(", ")
      o.add line
  o.join("\n") & "\n"

const Help = """CidrAllocationPlanner """ & Version & """

Audits an IPv4 and IPv6 address plan for overlaps and carves new blocks
out of pools without touching anything already allocated.

Usage:
  CidrAllocationPlanner [options] INVENTORY      (use - to read stdin)

Inventory lines (# starts a comment):
  pool    NAME CIDR [in=POOL] [isolated]
  used    NAME CIDR [in=POOL]
  reserve NAME CIDR [soft]
  request NAME /PREFIX|hosts=N in=POOL [count=K]

Options:
  --json               machine readable report
  --emit               print only the new 'used' lines, ready to append
  --strategy=S         bestfit (default) or lowest
  --cloud=C            none (default), aws, azure or gcp: sets reserved
                       addresses per subnet for hosts= and size checks
  --capacity=LIST      comma separated prefixes, e.g. 24,20,64: how many of
                       each still fit in every pool after the plan
  --warn-util=PCT      warn when a pool ends above PCT percent (default 90)
  --well-known         add soft reserves for Docker, Kubernetes, CGNAT and
                       link local ranges
  --normalize          accept CIDRs with host bits set, with a warning
  --version, --help

Exit codes: 0 clean, 1 conflicts, 2 unplaceable requests, 3 both,
            64 usage or parse error, 66 cannot read inventory.
"""

proc parseArgs(): Options =
  result = Options(strategy: sBestFit, cloud: cNone, warnUtil: DefaultWarnUtil)
  var p = initOptParser(commandLineParams())
  var positional: seq[string]
  while true:
    p.next()
    case p.kind
    of cmdEnd: break
    of cmdArgument: positional.add p.key
    of cmdShortOption, cmdLongOption:
      case p.key
      of "": positional.add "-"
      of "json": result.json = true
      of "emit": result.emit = true
      of "normalize": result.normalize = true
      of "well-known": result.wellKnown = true
      of "strategy":
        case p.val
        of "bestfit": result.strategy = sBestFit
        of "lowest": result.strategy = sLowest
        else: raise newException(UsageError, "--strategy takes bestfit or lowest")
      of "cloud":
        case p.val.toLowerAscii
        of "none": result.cloud = cNone
        of "aws": result.cloud = cAws
        of "azure": result.cloud = cAzure
        of "gcp": result.cloud = cGcp
        else: raise newException(UsageError, "--cloud takes none, aws, azure or gcp")
      of "capacity":
        for part in p.val.split(','):
          let s = part.strip().strip(trailing = false, chars = {'/'})
          if s.len == 0 or s.len > 3 or not s.allCharsInSet(Digits) or parseInt(s) > 128:
            raise newException(UsageError, "--capacity takes prefixes like 24,20,64")
          result.capacity.add parseInt(s)
      of "warn-util":
        try: result.warnUtil = parseFloat(p.val)
        except ValueError: raise newException(UsageError, "--warn-util takes a number")
      of "h", "help":
        stdout.write Help
        quit(ExitClean)
      of "version":
        echo Version
        quit(ExitClean)
      else: raise newException(UsageError, "unknown option --" & p.key)
  if result.json and result.emit: raise newException(UsageError, "pick one of --json or --emit")
  if positional.len != 1: raise newException(UsageError, "expected exactly one INVENTORY path")
  result.path = positional[0]

proc main() =
  var st: State
  try:
    st.opts = parseArgs()
  except UsageError as e:
    stderr.writeLine "error: " & e.msg & "\nrun with --help for usage"
    quit(ExitUsage)
  var text: string
  try:
    text = if st.opts.path == "-": stdin.readAll() else: readFile(st.opts.path)
  except IOError, OSError:
    stderr.writeLine "error: cannot read " & st.opts.path & ": " & getCurrentExceptionMsg()
    quit(ExitNoInput)
  st.loadInventory(text)
  if st.parseErrors.len == 0:
    st.resolveParents()
    st.checkSiblings()
    st.checkReserves()
    st.plan()
  var code = ExitClean
  if st.parseErrors.len > 0:
    code = ExitUsage
  else:
    st.buildReports()
    if st.conflicts.len > 0: code = code or ExitConflicts
    if st.unplaced.len > 0: code = code or ExitUnplaceable
  if st.opts.json:
    stdout.write st.renderJson(code)
  elif st.opts.emit and st.parseErrors.len == 0:
    stdout.write st.renderEmit()
    for f in st.conflicts: stderr.writeLine "conflict: line " & $f.line & ": " & f.message
    for u in st.unplaced: stderr.writeLine "unplaceable: " & u.name & ": " & u.reason
  else:
    let txt = st.renderText()
    if code == ExitUsage: stderr.write txt else: stdout.write txt
  quit(code)

when isMainModule:
  main()
