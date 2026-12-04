module EventTimeWatermarkPlanner

open System
open System.IO
open System.Text
open System.Text.Json
open System.Text.RegularExpressions
open System.Globalization
open System.Collections.Generic

exception UsageError of string
exception InputError of string

let ExitOk = 0
let ExitInfeasible = 1
let ExitBadInput = 2

let NoWatermark = Int64.MinValue
let MaxSaneMs = 253402300799999L // 9999-12-31T23:59:59.999Z
let BadSampleLimit = 5

[<Struct>]
type Event =
    { Key: int
      Ts: int64
      Ingest: int64
      Seq: int }

type TimeUnit =
    | Millis
    | Seconds
    | Micros
    | Nanos

type Options =
    { Input: string
      Format: string
      KeyField: string option
      EventField: string
      IngestField: string
      EventUnit: TimeUnit
      IngestUnit: TimeUnit
      Window: int64
      TargetDrop: float
      EmitInterval: int64
      IdleTimeout: int64
      ExtraBounds: int64 list
      MaxLatency: int64 option
      MaxLateness: int64 option
      MaxBadRate: float
      FutureTolerance: int64
      Json: bool
      Top: int }

// ---------------------------------------------------------------------------
// Integer time helpers. All internal time is int64 milliseconds since epoch.
// ---------------------------------------------------------------------------

let floorDiv (a: int64) (b: int64) =
    let q = a / b
    if a % b <> 0L && ((a < 0L) <> (b < 0L)) then q - 1L else q

let ceilDiv (a: int64) (b: int64) = -(floorDiv (-a) b)

let windowStart (ts: int64) (size: int64) = floorDiv ts size * size

let durationPattern =
    Regex(@"^\s*(\d+(?:\.\d+)?)\s*(ns|us|ms|s|m|h|d)?\s*$", RegexOptions.Compiled ||| RegexOptions.IgnoreCase)

let parseDuration (name: string) (text: string) : int64 =
    let m = durationPattern.Match text
    if not m.Success then
        raise (UsageError(sprintf "%s: cannot parse duration '%s' (examples: 250ms, 5s, 2m, 1h, 1d)" name text))
    let v = Double.Parse(m.Groups.[1].Value, CultureInfo.InvariantCulture)
    let factor =
        match m.Groups.[2].Value.ToLowerInvariant() with
        | "ns" -> 1e-6
        | "us" -> 1e-3
        | ""
        | "ms" -> 1.0
        | "s" -> 1000.0
        | "m" -> 60000.0
        | "h" -> 3600000.0
        | "d" -> 86400000.0
        | u -> raise (UsageError(sprintf "%s: unknown unit '%s'" name u))
    let ms = Math.Ceiling(v * factor)
    if Double.IsNaN ms || ms > 1e15 then
        raise (UsageError(sprintf "%s: duration '%s' is out of range" name text))
    int64 ms

let formatDuration (ms: int64) : string =
    if ms = Int64.MaxValue then "inf"
    elif ms < 0L then "-" + (if ms = Int64.MinValue then "inf" else (string (-ms) + "ms"))
    elif ms < 1000L then sprintf "%dms" ms
    elif ms < 60000L then
        let s = float ms / 1000.0
        if ms % 1000L = 0L then sprintf "%ds" (ms / 1000L) else s.ToString("0.###", CultureInfo.InvariantCulture) + "s"
    elif ms < 3600000L then
        let m = ms / 60000L
        let s = (ms % 60000L) / 1000L
        if s = 0L then sprintf "%dm" m else sprintf "%dm%02ds" m s
    elif ms < 86400000L then
        let h = ms / 3600000L
        let m = (ms % 3600000L) / 60000L
        if m = 0L then sprintf "%dh" h else sprintf "%dh%02dm" h m
    else
        let d = ms / 86400000L
        let h = (ms % 86400000L) / 3600000L
        if h = 0L then sprintf "%dd" d else sprintf "%dd%02dh" d h

let formatInstant (ms: int64) =
    if ms < -62135596800000L || ms > MaxSaneMs then string ms
    else DateTimeOffset.FromUnixTimeMilliseconds(ms).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture)

let pct (num: int64) (den: int64) = if den = 0L then 0.0 else 100.0 * float num / float den

let formatPct (p: float) =
    if p = 0.0 then "0%"
    elif p < 0.001 then "<0.001%"
    else p.ToString("0.###", CultureInfo.InvariantCulture) + "%"

/// Nearest rank quantile over an ascending sorted array.
let quantile (sorted: int64[]) (q: float) : int64 =
    if sorted.Length = 0 then 0L
    else
        let rank = int (Math.Ceiling(q * float sorted.Length)) - 1
        sorted.[max 0 (min (sorted.Length - 1) rank)]

// ---------------------------------------------------------------------------
// Timestamp parsing
// ---------------------------------------------------------------------------

let offsetSuffix = Regex(@"(Z|[+-]\d{2}:?\d{2})\s*$", RegexOptions.Compiled ||| RegexOptions.IgnoreCase)

type ParsedTime =
    | Parsed of int64 * naive: bool
    | Unparseable of string

let numberToMs (u: TimeUnit) (v: float) : ParsedTime =
    if Double.IsNaN v || Double.IsInfinity v then Unparseable "non finite number"
    else
        let ms =
            match u with
            | Millis -> Math.Floor v
            | Seconds -> Math.Floor(v * 1000.0)
            | Micros -> Math.Floor(v / 1000.0)
            | Nanos -> Math.Floor(v / 1e6)
        if abs ms > float MaxSaneMs then Unparseable(sprintf "timestamp %g is out of range for unit %A" v u)
        else Parsed(int64 ms, false)

let integerToMs (u: TimeUnit) (v: int64) : ParsedTime =
    let ms =
        match u with
        | Millis -> Some v
        | Seconds -> if abs v > MaxSaneMs / 1000L then None else Some(v * 1000L)
        | Micros -> Some(floorDiv v 1000L)
        | Nanos -> Some(floorDiv v 1000000L)
    match ms with
    | Some ms when abs ms <= MaxSaneMs -> Parsed(ms, false)
    | _ -> Unparseable(sprintf "timestamp %d is out of range for unit %A" v u)

let parseTimeText (u: TimeUnit) (raw: string) : ParsedTime =
    let s = raw.Trim()
    if s.Length = 0 then Unparseable "empty timestamp"
    else
        match Int64.TryParse(s, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture) with
        | true, v -> integerToMs u v
        | _ ->
            match Double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture) with
            | true, v -> numberToMs u v
            | _ ->
                let styles = DateTimeStyles.AssumeUniversal ||| DateTimeStyles.AllowWhiteSpaces
                match DateTimeOffset.TryParse(s, CultureInfo.InvariantCulture, styles) with
                | true, dto -> Parsed(dto.ToUnixTimeMilliseconds(), not (offsetSuffix.IsMatch s))
                | _ -> Unparseable(sprintf "cannot parse timestamp '%s'" (if s.Length > 40 then s.Substring(0, 40) + "..." else s))

let parseTimeJson (u: TimeUnit) (el: JsonElement) : ParsedTime =
    match el.ValueKind with
    | JsonValueKind.Number ->
        match el.TryGetInt64() with
        | true, v -> integerToMs u v
        | _ -> numberToMs u (el.GetDouble())
    | JsonValueKind.String -> parseTimeText u (el.GetString())
    | JsonValueKind.Null -> Unparseable "timestamp is null"
    | k -> Unparseable(sprintf "timestamp has JSON kind %A" k)

// ---------------------------------------------------------------------------
// Input: JSONL with dotted field paths, or RFC 4180 CSV with a header row.
// ---------------------------------------------------------------------------

type LoadStats =
    { mutable Records: int
      mutable Bad: int
      mutable Naive: int
      BadSamples: ResizeArray<string> }

type Loaded =
    { Events: Event[]
      KeyNames: string[]
      Stats: LoadStats }

let tryPath (root: JsonElement) (path: string[]) : JsonElement option =
    let mutable cur = root
    let mutable ok = true
    let mutable i = 0
    while ok && i < path.Length do
        if cur.ValueKind = JsonValueKind.Object then
            match cur.TryGetProperty(path.[i]) with
            | true, next -> cur <- next
            | _ -> ok <- false
        else ok <- false
        i <- i + 1
    if ok then Some cur else None

let keyText (el: JsonElement) : string option =
    match el.ValueKind with
    | JsonValueKind.String -> Some(el.GetString())
    | JsonValueKind.Number -> Some(el.GetRawText())
    | JsonValueKind.True -> Some "true"
    | JsonValueKind.False -> Some "false"
    | _ -> None

/// Reads one CSV record, honouring quoted fields that contain commas, quotes and newlines.
/// Returns None at end of input. Raises InputError on an unterminated quote.
let readCsvRecord (r: TextReader) (lineNo: int ref) : string[] option =
    let fields = ResizeArray<string>()
    let sb = StringBuilder()
    let mutable inQuotes = false
    let mutable finished = false
    let mutable sawAny = false
    let startLine = lineNo.Value + 1
    while not finished do
        let c = r.Read()
        if c = -1 then
            if inQuotes then raise (InputError(sprintf "CSV record starting at line %d has an unterminated quote" startLine))
            finished <- true
        else
            sawAny <- true
            let ch = char c
            if inQuotes then
                if ch = '"' then
                    if r.Peek() = int '"' then
                        r.Read() |> ignore
                        sb.Append('"') |> ignore
                    else inQuotes <- false
                else
                    if ch = '\n' then lineNo.Value <- lineNo.Value + 1
                    sb.Append(ch) |> ignore
            else
                match ch with
                | '"' when sb.Length = 0 -> inQuotes <- true
                | ',' ->
                    fields.Add(sb.ToString())
                    sb.Clear() |> ignore
                | '\r' -> if r.Peek() = int '\n' then () else (lineNo.Value <- lineNo.Value + 1; finished <- true)
                | '\n' ->
                    lineNo.Value <- lineNo.Value + 1
                    finished <- true
                | _ -> sb.Append(ch) |> ignore
    if not sawAny then None
    else
        fields.Add(sb.ToString())
        Some(fields.ToArray())

let loadEvents (opts: Options) : Loaded =
    let stats =
        { Records = 0
          Bad = 0
          Naive = 0
          BadSamples = ResizeArray() }
    let events = ResizeArray<Event>()
    let keyIds = Dictionary<string, int>(StringComparer.Ordinal)
    let keyNames = ResizeArray<string>()
    let intern (k: string) =
        match keyIds.TryGetValue k with
        | true, id -> id
        | _ ->
            let id = keyNames.Count
            keyIds.[k] <- id
            keyNames.Add k
            id
    let bad (line: int) (reason: string) =
        stats.Bad <- stats.Bad + 1
        if stats.BadSamples.Count < BadSampleLimit then stats.BadSamples.Add(sprintf "line %d: %s" line reason)
    let accept (line: int) (key: string) (ts: ParsedTime) (ing: ParsedTime) =
        match ts, ing with
        | Unparseable why, _ -> bad line ("event time: " + why)
        | _, Unparseable why -> bad line ("ingest time: " + why)
        | Parsed(t, n1), Parsed(i, n2) ->
            if n1 || n2 then stats.Naive <- stats.Naive + 1
            if events.Count = Int32.MaxValue then raise (InputError "more than 2^31 events; split the input")
            events.Add(
                { Key = intern key
                  Ts = t
                  Ingest = i
                  Seq = events.Count }
            )

    use reader: TextReader =
        if opts.Input = "-" then new StreamReader(Console.OpenStandardInput(), Encoding.UTF8, true, 1 <<< 16) :> TextReader
        else
            if not (File.Exists opts.Input) then raise (UsageError(sprintf "input file not found: %s" opts.Input))
            new StreamReader(opts.Input, Encoding.UTF8, true, 1 <<< 16) :> TextReader

    match opts.Format with
    | "jsonl" ->
        let keyPath = opts.KeyField |> Option.map (fun k -> k.Split('.'))
        let evPath = opts.EventField.Split('.')
        let ingPath = opts.IngestField.Split('.')
        let docOpts = JsonDocumentOptions(AllowTrailingCommas = false, MaxDepth = 64)
        let mutable lineNo = 0
        let mutable line = reader.ReadLine()
        while not (isNull line) do
            lineNo <- lineNo + 1
            if not (String.IsNullOrWhiteSpace line) then
                stats.Records <- stats.Records + 1
                try
                    use doc = JsonDocument.Parse(line, docOpts)
                    let root = doc.RootElement
                    if root.ValueKind <> JsonValueKind.Object then bad lineNo "record is not a JSON object"
                    else
                        let key =
                            match keyPath with
                            | None -> Some "_"
                            | Some p -> tryPath root p |> Option.bind keyText
                        match key with
                        | None -> bad lineNo (sprintf "missing or non scalar key field '%s'" (defaultArg opts.KeyField ""))
                        | Some key ->
                            match tryPath root evPath, tryPath root ingPath with
                            | None, _ -> bad lineNo (sprintf "missing event time field '%s'" opts.EventField)
                            | _, None -> bad lineNo (sprintf "missing ingest time field '%s'" opts.IngestField)
                            | Some e, Some i -> accept lineNo key (parseTimeJson opts.EventUnit e) (parseTimeJson opts.IngestUnit i)
                with :? JsonException as ex ->
                    bad lineNo ("invalid JSON: " + ex.Message.Split('.').[0])
            line <- reader.ReadLine()
    | "csv" ->
        let lineNo = ref 0
        let header =
            match readCsvRecord reader lineNo with
            | None -> raise (InputError "CSV input is empty: a header row is required")
            | Some h -> h |> Array.map (fun s -> s.Trim().TrimStart('﻿'))
        let col (name: string) =
            match Array.tryFindIndex (fun h -> String.Equals(h, name, StringComparison.Ordinal)) header with
            | Some i -> i
            | None -> raise (InputError(sprintf "CSV header has no column '%s' (found: %s)" name (String.Join(", ", header))))
        let keyCol = opts.KeyField |> Option.map col
        let evCol = col opts.EventField
        let ingCol = col opts.IngestField
        let mutable fin = false
        while not fin do
            let start = lineNo.Value + 1
            match readCsvRecord reader lineNo with
            | None -> fin <- true
            | Some rec' when rec'.Length = 1 && rec'.[0].Trim().Length = 0 -> ()
            | Some rec' ->
                stats.Records <- stats.Records + 1
                if rec'.Length <> header.Length then
                    bad start (sprintf "expected %d columns, found %d" header.Length rec'.Length)
                else
                    let key =
                        match keyCol with
                        | None -> "_"
                        | Some k -> rec'.[k]
                    accept start key (parseTimeText opts.EventUnit rec'.[evCol]) (parseTimeText opts.IngestUnit rec'.[ingCol])
    | f -> raise (UsageError(sprintf "unknown format '%s' (use jsonl or csv)" f))

    { Events = events.ToArray()
      KeyNames = keyNames.ToArray()
      Stats = stats }

// ---------------------------------------------------------------------------
// Disorder profile: computed once, in arrival order, independent of any bound.
// ---------------------------------------------------------------------------

type PartitionProfile =
    { Name: string
      Events: int
      DelayP50: int64
      DelayP99: int64
      LagP99: int64
      LagMax: int64
      GapP99: int64
      GapMax: int64
      FutureEvents: int
      EventTimeBehindGlobalP50: int64 }

type Profile =
    { Lag: int64[] // per partition out of orderness, sorted
      CrossLag: int64[] // distance behind the global max event time, sorted
      Delay: int64[] // ingest minus event time, sorted (may be negative)
      Partitions: PartitionProfile[]
      FutureEvents: int
      MinTs: int64
      MaxTs: int64
      MinIngest: int64
      MaxIngest: int64 }

let buildProfile (evs: Event[]) (names: string[]) (futureTolerance: int64) : Profile =
    let p = names.Length
    let n = evs.Length
    let maxTs = Array.create p Int64.MinValue
    let lastIngest = Array.create p Int64.MinValue
    let lagAll = Array.zeroCreate<int64> n
    let cross = Array.zeroCreate<int64> n
    let delay = Array.zeroCreate<int64> n
    let perDelay = Array.init p (fun _ -> ResizeArray<int64>())
    let perLag = Array.init p (fun _ -> ResizeArray<int64>())
    let perGap = Array.init p (fun _ -> ResizeArray<int64>())
    let perBehind = Array.init p (fun _ -> ResizeArray<int64>())
    let future = Array.zeroCreate<int> p
    let mutable globalMax = Int64.MinValue
    let mutable minTs = Int64.MaxValue
    for i in 0 .. n - 1 do
        let e = evs.[i]
        let k = e.Key
        let lag = if maxTs.[k] = Int64.MinValue then 0L else max 0L (maxTs.[k] - e.Ts)
        lagAll.[i] <- lag
        perLag.[k].Add lag
        cross.[i] <- (if globalMax = Int64.MinValue then 0L else max 0L (globalMax - e.Ts))
        let d = e.Ingest - e.Ts
        delay.[i] <- d
        perDelay.[k].Add d
        if d < -futureTolerance then future.[k] <- future.[k] + 1
        if lastIngest.[k] <> Int64.MinValue then perGap.[k].Add(e.Ingest - lastIngest.[k])
        lastIngest.[k] <- e.Ingest
        if e.Ts > maxTs.[k] then maxTs.[k] <- e.Ts
        if e.Ts > globalMax then globalMax <- e.Ts
        if e.Ts < minTs then minTs <- e.Ts
        perBehind.[k].Add(globalMax - maxTs.[k])
    let sortArr (r: ResizeArray<int64>) =
        let a = r.ToArray()
        Array.sortInPlace a
        a
    let parts =
        Array.init p (fun k ->
            let dl = sortArr perDelay.[k]
            let lg = sortArr perLag.[k]
            let gp = sortArr perGap.[k]
            let bh = sortArr perBehind.[k]
            { Name = names.[k]
              Events = dl.Length
              DelayP50 = quantile dl 0.5
              DelayP99 = quantile dl 0.99
              LagP99 = quantile lg 0.99
              LagMax = (if lg.Length = 0 then 0L else lg.[lg.Length - 1])
              GapP99 = quantile gp 0.99
              GapMax = (if gp.Length = 0 then 0L else gp.[gp.Length - 1])
              FutureEvents = future.[k]
              EventTimeBehindGlobalP50 = quantile bh 0.5 })
    Array.sortInPlace lagAll
    Array.sortInPlace cross
    Array.sortInPlace delay
    { Lag = lagAll
      CrossLag = cross
      Delay = delay
      Partitions = parts
      FutureEvents = Array.sum future
      MinTs = minTs
      MaxTs = globalMax
      MinIngest = (if n = 0 then 0L else evs.[0].Ingest)
      MaxIngest = (if n = 0 then 0L else evs.[n - 1].Ingest) }

// ---------------------------------------------------------------------------
// Watermark simulation.
//
// Models a bounded out of orderness generator per partition (watermark =
// max event time seen - bound - 1), combined by taking the minimum over active
// partitions, emitted periodically on processing time ticks, never moving
// backwards, with optional idleness that drops silent partitions from the min.
// Tumbling event time windows fire when the watermark reaches end - 1. An
// element whose window has already fired is dropped unless allowed lateness
// covers it; we record exactly how much lateness each one would need.
// ---------------------------------------------------------------------------

type SimResult =
    { Bound: int64
      ElementLate: int64
      WindowDropped: int64
      LatenessForTarget: int64
      LateFirings: int64
      FiredWindows: int
      CensoredWindows: int
      TrailingWindows: int
      FireP50: int64
      FireP99: int64
      FireMax: int64
      FreshnessP50: int64
      FreshnessP99: int64
      IdleEpisodes: int
      HolderMs: int64[] }

let simulate (evs: Event[]) (nKeys: int) (opts: Options) (allowedDrops: int64) (bound: int64) : SimResult =
    let w = opts.Window
    let interval = opts.EmitInterval
    let idle = opts.IdleTimeout
    let maxTs = Array.create nKeys Int64.MinValue
    let lastSeen = Array.create nKeys Int64.MinValue
    let known = Array.zeroCreate<bool> nKeys
    let active = Array.zeroCreate<bool> nKeys
    let holderMs = Array.zeroCreate<int64> nKeys
    let activeByTs = SortedSet<struct (int64 * int)>()
    let activeBySeen = SortedSet<struct (int64 * int)>()
    let openWindows = SortedSet<int64>()
    let fireLat = ResizeArray<int64>()
    let needs = ResizeArray<int64>()
    let freshness = ResizeArray<int64>(evs.Length)
    let wm = ref NoWatermark
    let lastTick = ref Int64.MinValue
    let prevEval = ref Int64.MinValue
    let holder = ref -1
    let mutable elementLate = 0L
    let mutable globalMaxTs = Int64.MinValue
    let idleEpisodes = ref 0

    let fire (at: int64) =
        let mutable go = true
        while go && openWindows.Count > 0 do
            let s = openWindows.Min
            if s + w - 1L <= wm.Value then
                openWindows.Remove s |> ignore
                fireLat.Add(at - (s + w))
            else go <- false

    let evaluate (at: int64) =
        if holder.Value >= 0 && prevEval.Value <> Int64.MinValue then holderMs.[holder.Value] <- holderMs.[holder.Value] + (at - prevEval.Value)
        prevEval.Value <- at
        if activeByTs.Count > 0 then
            let struct (m, k) = activeByTs.Min
            holder.Value <- k
            let candidate = m - bound - 1L
            if candidate > wm.Value then
                wm.Value <- candidate
                fire at
        else holder.Value <- -1

    let markIdle (k: int) =
        activeByTs.Remove(struct (maxTs.[k], k)) |> ignore
        activeBySeen.Remove(struct (lastSeen.[k], k)) |> ignore
        active.[k] <- false
        idleEpisodes.Value <- idleEpisodes.Value + 1

    /// Applies every idleness expiry that falls before `limit`, re-evaluating the
    /// watermark at the first emission tick at or after each expiry.
    let expireBefore (limit: int64) =
        if idle > 0L then
            let mutable go = true
            while go && activeBySeen.Count > 0 do
                let struct (seen, _) = activeBySeen.Min
                let expiry = seen + idle
                let at = if interval > 0L then ceilDiv expiry interval * interval else expiry
                if at <= limit && at > lastTick.Value then
                    let mutable more = true
                    while more && activeBySeen.Count > 0 do
                        let struct (s2, k2) = activeBySeen.Min
                        if s2 + idle <= at then markIdle k2 else more <- false
                    evaluate at
                    lastTick.Value <- at
                elif at <= lastTick.Value then
                    // Expiry lands on a tick already evaluated: apply it there without a new emission.
                    let struct (_, k) = activeBySeen.Min
                    markIdle k
                else go <- false

    for e in evs do
        let t = e.Ingest
        if interval > 0L then
            let tick = floorDiv t interval * interval
            if tick > lastTick.Value then
                expireBefore tick
                if tick > lastTick.Value then
                    evaluate tick
                    lastTick.Value <- tick
        else
            expireBefore (t - 1L)
            evaluate t
            lastTick.Value <- t

        if wm.Value <> NoWatermark then
            freshness.Add(t - wm.Value)
            if e.Ts <= wm.Value then elementLate <- elementLate + 1L
        let s = windowStart e.Ts w
        let lastMs = s + w - 1L
        if wm.Value <> NoWatermark && lastMs <= wm.Value then needs.Add(wm.Value - lastMs + 1L)
        else openWindows.Add s |> ignore

        if e.Ts > globalMaxTs then globalMaxTs <- e.Ts
        let k = e.Key
        if not known.[k] then
            known.[k] <- true
            active.[k] <- true
            maxTs.[k] <- e.Ts
            activeByTs.Add(struct (e.Ts, k)) |> ignore
        elif not active.[k] then
            active.[k] <- true
            if e.Ts > maxTs.[k] then maxTs.[k] <- e.Ts
            activeByTs.Add(struct (maxTs.[k], k)) |> ignore
        elif e.Ts > maxTs.[k] then
            activeByTs.Remove(struct (maxTs.[k], k)) |> ignore
            maxTs.[k] <- e.Ts
            activeByTs.Add(struct (e.Ts, k)) |> ignore
        if idle > 0L then
            if lastSeen.[k] <> Int64.MinValue then activeBySeen.Remove(struct (lastSeen.[k], k)) |> ignore
            lastSeen.[k] <- t
            activeBySeen.Add(struct (t, k)) |> ignore
        else lastSeen.[k] <- t

    // Windows still open at end of input would bias latency downward if dropped:
    // wider bounds fire later, so their slowest windows fall off the end of the data.
    // A window that a wider watermark could still have fired (end <= max event time)
    // is counted as censored with the time elapsed until the last arrival, a lower
    // bound that keeps latency monotone in the bound. Windows ending after the last
    // event time can never fire on this data under any bound and are left out.
    let fired = fireLat.Count
    let lastIngest = if evs.Length = 0 then 0L else evs.[evs.Length - 1].Ingest
    let mutable censored = 0
    let mutable trailing = 0
    for s in openWindows do
        if s + w <= globalMaxTs then
            censored <- censored + 1
            fireLat.Add(max 0L (lastIngest - (s + w)))
        else trailing <- trailing + 1
    let lat = fireLat.ToArray()
    Array.sortInPlace lat
    let fr = freshness.ToArray()
    Array.sortInPlace fr
    let nd = needs.ToArray()
    Array.sortInPlace nd
    let dropped = int64 nd.Length
    // Smallest allowed lateness that leaves at most `allowedDrops` elements dropped:
    // every element needing more than L is lost, so L is the (k+1)th largest need.
    let lateness =
        if dropped <= allowedDrops then 0L
        else nd.[nd.Length - 1 - int allowedDrops]
    let lateFirings =
        if lateness = 0L then 0L
        else
            let mutable c = 0L
            for x in nd do
                if x <= lateness then c <- c + 1L
            c
    { Bound = bound
      ElementLate = elementLate
      WindowDropped = dropped
      LatenessForTarget = lateness
      LateFirings = lateFirings
      FiredWindows = fired
      CensoredWindows = censored
      TrailingWindows = trailing
      FireP50 = (if lat.Length = 0 then Int64.MaxValue else quantile lat 0.5)
      FireP99 = (if lat.Length = 0 then Int64.MaxValue else quantile lat 0.99)
      FireMax = (if lat.Length = 0 then Int64.MaxValue else lat.[lat.Length - 1])
      FreshnessP50 = (if fr.Length = 0 then Int64.MaxValue else quantile fr 0.5)
      FreshnessP99 = (if fr.Length = 0 then Int64.MaxValue else quantile fr 0.99)
      IdleEpisodes = idleEpisodes.Value
      HolderMs = holderMs }

// ---------------------------------------------------------------------------
// Planning: monotone searches over the bound.
// Drops are non increasing in the bound (the emitted watermark at every tick is
// non increasing in it), so the smallest bound meeting the drop target is found
// by exact binary search. Fire latency is non decreasing in the bound per window.
// ---------------------------------------------------------------------------

type Plan =
    { Bound: int64
      Lateness: int64
      Reason: string
      Sim: SimResult }

type Outcome =
    { Plan: Plan option
      Failure: string option
      Frontier: SimResult[] }

let plan (evs: Event[]) (nKeys: int) (opts: Options) (prof: Profile) : Outcome =
    let n = int64 evs.Length
    let allowed = int64 (Math.Floor(opts.TargetDrop * float n))
    let cache = Dictionary<int64, SimResult>()
    let sim b =
        match cache.TryGetValue b with
        | true, r -> r
        | _ ->
            let r = simulate evs nKeys opts allowed b
            cache.[b] <- r
            r
    let meetsDrop b = (sim b).WindowDropped <= allowed

    // Any bound wider than the whole event time span cannot make anything late.
    let span = max 1L (prof.MaxTs - prof.MinTs + opts.Window + 1L)
    let maxLag = if prof.Lag.Length = 0 then 0L else prof.Lag.[prof.Lag.Length - 1]
    let boundForDrop =
        if meetsDrop 0L then 0L
        else
            let mutable lo = 0L
            let mutable hi = max 1L maxLag
            while not (meetsDrop hi) && hi < span do
                lo <- hi
                hi <- min span (hi * 2L)
            while hi - lo > 1L do
                let mid = lo + (hi - lo) / 2L
                if meetsDrop mid then hi <- mid else lo <- mid
            hi

    let dropPlan = sim boundForDrop
    let result =
        match opts.MaxLatency with
        | None ->
            Choice1Of2
                { Bound = boundForDrop
                  Lateness = 0L
                  Reason = "smallest bound that meets the drop target with no allowed lateness"
                  Sim = dropPlan }
        | Some target when dropPlan.FireP99 <= target ->
            Choice1Of2
                { Bound = boundForDrop
                  Lateness = 0L
                  Reason = "smallest bound that meets the drop target also meets the fire latency target"
                  Sim = dropPlan }
        | Some target ->
            let zero = sim 0L
            if zero.FireP99 > target then
                Choice2Of2(
                    sprintf
                        "fire latency target %s is unreachable: even a zero bound gives p99 %s. The floor comes from ingest delay, the emit interval and partitions holding the watermark back"
                        (formatDuration target)
                        (formatDuration zero.FireP99)
                )
            else
                let mutable lo = 0L
                let mutable hi = boundForDrop
                while hi - lo > 1L do
                    let mid = lo + (hi - lo) / 2L
                    if (sim mid).FireP99 <= target then lo <- mid else hi <- mid
                let s = sim lo
                Choice1Of2
                    { Bound = lo
                      Lateness = s.LatenessForTarget
                      Reason = "largest bound inside the fire latency target, with allowed lateness absorbing the remaining late elements"
                      Sim = s }

    let gated =
        match result with
        | Choice2Of2 why -> Choice2Of2 why
        | Choice1Of2 p ->
            match opts.MaxLateness with
            | Some cap when p.Lateness > cap ->
                Choice2Of2(
                    sprintf
                        "the plan needs allowed lateness %s, above the --max-lateness budget of %s. Relax the latency target, the drop target or the state budget"
                        (formatDuration p.Lateness)
                        (formatDuration cap)
                )
            | _ -> Choice1Of2 p

    let candidates =
        [ yield 0L
          for q in [ 0.5; 0.9; 0.99; 0.999 ] do
              yield quantile prof.Lag q
          yield maxLag
          yield boundForDrop
          yield! opts.ExtraBounds
          match gated with
          | Choice1Of2 p -> yield p.Bound
          | _ -> () ]
        |> List.distinct
        |> List.sort
    let frontier = candidates |> List.map sim |> List.toArray
    match gated with
    | Choice1Of2 p ->
        { Plan = Some p
          Failure = None
          Frontier = frontier }
    | Choice2Of2 why ->
        { Plan = None
          Failure = Some why
          Frontier = frontier }

// ---------------------------------------------------------------------------
// Reporting
// ---------------------------------------------------------------------------

let suggestedIdleTimeout (prof: Profile) =
    let gaps = prof.Partitions |> Array.filter (fun p -> p.Events > 1) |> Array.map (fun p -> p.GapP99)
    if gaps.Length = 0 then 0L else Array.max gaps * 2L

let holders (names: string[]) (s: SimResult) (top: int) =
    let total = Array.sum s.HolderMs
    s.HolderMs
    |> Array.mapi (fun k ms -> (names.[k], ms))
    |> Array.filter (fun (_, ms) -> ms > 0L)
    |> Array.sortByDescending snd
    |> Array.truncate top
    |> Array.map (fun (name, ms) -> (name, ms, pct ms total))

let writeText (opts: Options) (loaded: Loaded) (prof: Profile) (outcome: Outcome) =
    let o = Console.Out
    let n = int64 loaded.Events.Length
    let st = loaded.Stats
    o.WriteLine("Event Time Watermark Planner")
    o.WriteLine(
        sprintf
            "input %s (%s): %d events, %d partitions, %d bad records (%s)"
            (if opts.Input = "-" then "stdin" else opts.Input)
            opts.Format
            n
            loaded.KeyNames.Length
            st.Bad
            (formatPct (pct (int64 st.Bad) (int64 st.Records)))
    )
    for s in st.BadSamples do
        o.WriteLine("  " + s)
    if st.Naive > 0 then
        o.WriteLine(sprintf "  note: %d records had timestamps with no UTC offset; they were read as UTC" st.Naive)
    o.WriteLine(sprintf "event time   %s .. %s" (formatInstant prof.MinTs) (formatInstant prof.MaxTs))
    o.WriteLine(sprintf "ingest time  %s .. %s" (formatInstant prof.MinIngest) (formatInstant prof.MaxIngest))
    o.WriteLine(
        sprintf
            "window %s, emit interval %s, idle timeout %s, drop target %s (%d of %d events)"
            (formatDuration opts.Window)
            (if opts.EmitInterval = 0L then "per event" else formatDuration opts.EmitInterval)
            (if opts.IdleTimeout = 0L then "off" else formatDuration opts.IdleTimeout)
            (formatPct (opts.TargetDrop * 100.0))
            (int64 (Math.Floor(opts.TargetDrop * float n)))
            n
    )
    o.WriteLine()
    o.WriteLine("Disorder profile                 p50        p90        p99      p99.9        max")
    let row (label: string) (a: int64[]) =
        let f q = (formatDuration (quantile a q)).PadLeft(11)
        let mx = if a.Length = 0 then "0ms" else formatDuration a.[a.Length - 1]
        o.WriteLine(sprintf "  %-28s%s%s%s%s%s" label (f 0.5) (f 0.9) (f 0.99) (f 0.999) (mx.PadLeft(11)))
    row "lag within partition" prof.Lag
    row "lag behind global max" prof.CrossLag
    row "ingest delay" prof.Delay
    if prof.FutureEvents > 0 then
        o.WriteLine(
            sprintf
                "  warning: %d events carry an event time more than %s ahead of their ingest time. Each one pushes its partition watermark forward and can drop everything behind it"
                prof.FutureEvents
                (formatDuration opts.FutureTolerance)
        )
    o.WriteLine()
    o.WriteLine("Frontier (each row is a full simulation at that bound, allowed lateness 0)")
    o.WriteLine("        bound   elem late  window drop    fire p50    fire p99    fire max  fresh p99  lateness for target  late firings")
    for s in outcome.Frontier do
        let mark =
            match outcome.Plan with
            | Some p when p.Bound = s.Bound -> "*"
            | _ -> " "
        o.WriteLine(
            sprintf
                "%s%12s%12s%13s%12s%12s%12s%11s%21s%14d"
                mark
                (formatDuration s.Bound)
                (formatPct (pct s.ElementLate n))
                (formatPct (pct s.WindowDropped n))
                (formatDuration s.FireP50)
                (formatDuration s.FireP99)
                (formatDuration s.FireMax)
                (formatDuration s.FreshnessP99)
                (formatDuration s.LatenessForTarget)
                s.LateFirings
        )
    o.WriteLine()
    let focus =
        match outcome.Plan with
        | Some p -> p.Sim
        | None -> outcome.Frontier.[outcome.Frontier.Length - 1]
    o.WriteLine(sprintf "Watermark holders at bound %s (share of processing time each partition was the minimum)" (formatDuration focus.Bound))
    let byName = prof.Partitions |> Array.map (fun p -> p.Name, p) |> dict
    for (name, _, share) in holders loaded.KeyNames focus opts.Top do
        let p = byName.[name]
        o.WriteLine(
            sprintf
                "  %-24s %8s  events %-9d behind global p50 %-9s delay p99 %-9s gap max %-9s future %d"
                (if name.Length > 24 then name.Substring(0, 21) + "..." else name)
                (formatPct share)
                p.Events
                (formatDuration p.EventTimeBehindGlobalP50)
                (formatDuration p.DelayP99)
                (formatDuration p.GapMax)
                p.FutureEvents
        )
    if opts.IdleTimeout = 0L then
        let sug = suggestedIdleTimeout prof
        if sug > 0L then
            o.WriteLine(
                sprintf
                    "  idleness is off. If a sparse partition is holding the watermark, try --idle-timeout %s (twice the worst partition p99 gap) and compare"
                    (formatDuration sug)
            )
    else
        o.WriteLine(sprintf "  idle episodes at this bound: %d" focus.IdleEpisodes)
    if focus.CensoredWindows > 0 then
        o.WriteLine(
            sprintf
                "  %d windows had not fired by the last arrival; their latency counts as time until end of input, a lower bound"
                focus.CensoredWindows
        )
    if focus.TrailingWindows > 0 then
        o.WriteLine(sprintf "  %d trailing windows end after the last event time and are excluded from fire latency" focus.TrailingWindows)
    o.WriteLine()
    match outcome.Plan, outcome.Failure with
    | Some p, _ ->
        o.WriteLine("Recommendation")
        o.WriteLine(sprintf "  out of orderness bound  %s" (formatDuration p.Bound))
        o.WriteLine(sprintf "  allowed lateness        %s" (formatDuration p.Lateness))
        o.WriteLine(sprintf "  why                     %s" p.Reason)
        o.WriteLine(
            sprintf
                "  expected                window drop %s after lateness, fire p99 %s, %d late firings, state kept %s per window"
                (formatPct (pct (if p.Lateness = 0L then p.Sim.WindowDropped else p.Sim.WindowDropped - p.Sim.LateFirings) n))
                (formatDuration p.Sim.FireP99)
                (if p.Lateness = 0L then 0L else p.Sim.LateFirings)
                (formatDuration (opts.Window + p.Lateness))
        )
        o.WriteLine("verdict: PASS")
    | None, Some why ->
        o.WriteLine("verdict: FAIL")
        o.WriteLine("  " + why)
    | None, None -> o.WriteLine("verdict: FAIL")

let writeJson (opts: Options) (loaded: Loaded) (prof: Profile) (outcome: Outcome) =
    use stdout = Console.OpenStandardOutput()
    use w = new Utf8JsonWriter(stdout, JsonWriterOptions(Indented = true))
    let n = int64 loaded.Events.Length
    let dur (name: string) (v: int64) =
        if v = Int64.MaxValue then w.WriteNull(name) else w.WriteNumber(name, v)
    let quants (name: string) (a: int64[]) =
        w.WriteStartObject(name)
        for (label, q) in [ "p50", 0.5; "p90", 0.9; "p99", 0.99; "p999", 0.999 ] do
            w.WriteNumber(label, quantile a q)
        w.WriteNumber("max", (if a.Length = 0 then 0L else a.[a.Length - 1]))
        w.WriteEndObject()
    let simObj (s: SimResult) =
        w.WriteStartObject()
        w.WriteNumber("bound_ms", s.Bound)
        w.WriteNumber("element_late", s.ElementLate)
        w.WriteNumber("window_dropped", s.WindowDropped)
        w.WriteNumber("window_drop_rate", (if n = 0L then 0.0 else float s.WindowDropped / float n))
        dur "fire_p50_ms" s.FireP50
        dur "fire_p99_ms" s.FireP99
        dur "fire_max_ms" s.FireMax
        dur "freshness_p50_ms" s.FreshnessP50
        dur "freshness_p99_ms" s.FreshnessP99
        w.WriteNumber("lateness_for_target_ms", s.LatenessForTarget)
        w.WriteNumber("late_firings", s.LateFirings)
        w.WriteNumber("fired_windows", s.FiredWindows)
        w.WriteNumber("censored_windows", s.CensoredWindows)
        w.WriteNumber("trailing_windows", s.TrailingWindows)
        w.WriteNumber("idle_episodes", s.IdleEpisodes)
        w.WriteEndObject()
    w.WriteStartObject()
    w.WriteString("tool", "EventTimeWatermarkPlanner")
    w.WriteStartObject("input")
    w.WriteString("source", (if opts.Input = "-" then "stdin" else opts.Input))
    w.WriteString("format", opts.Format)
    w.WriteNumber("records", loaded.Stats.Records)
    w.WriteNumber("events", n)
    w.WriteNumber("bad_records", loaded.Stats.Bad)
    w.WriteNumber("naive_timestamps", loaded.Stats.Naive)
    w.WriteNumber("partitions", loaded.KeyNames.Length)
    w.WriteStartArray("bad_samples")
    for s in loaded.Stats.BadSamples do
        w.WriteStringValue s
    w.WriteEndArray()
    w.WriteEndObject()
    w.WriteStartObject("settings")
    w.WriteNumber("window_ms", opts.Window)
    w.WriteNumber("emit_interval_ms", opts.EmitInterval)
    w.WriteNumber("idle_timeout_ms", opts.IdleTimeout)
    w.WriteNumber("target_drop", opts.TargetDrop)
    match opts.MaxLatency with
    | Some v -> w.WriteNumber("max_latency_ms", v)
    | None -> w.WriteNull("max_latency_ms")
    match opts.MaxLateness with
    | Some v -> w.WriteNumber("max_lateness_ms", v)
    | None -> w.WriteNull("max_lateness_ms")
    w.WriteEndObject()
    w.WriteStartObject("profile")
    quants "lag_within_partition_ms" prof.Lag
    quants "lag_behind_global_ms" prof.CrossLag
    quants "ingest_delay_ms" prof.Delay
    w.WriteNumber("future_events", prof.FutureEvents)
    w.WriteNumber("suggested_idle_timeout_ms", suggestedIdleTimeout prof)
    w.WriteStartArray("partitions")
    for p in prof.Partitions do
        w.WriteStartObject()
        w.WriteString("name", p.Name)
        w.WriteNumber("events", p.Events)
        w.WriteNumber("delay_p50_ms", p.DelayP50)
        w.WriteNumber("delay_p99_ms", p.DelayP99)
        w.WriteNumber("lag_p99_ms", p.LagP99)
        w.WriteNumber("lag_max_ms", p.LagMax)
        w.WriteNumber("gap_p99_ms", p.GapP99)
        w.WriteNumber("gap_max_ms", p.GapMax)
        w.WriteNumber("future_events", p.FutureEvents)
        w.WriteNumber("behind_global_p50_ms", p.EventTimeBehindGlobalP50)
        w.WriteEndObject()
    w.WriteEndArray()
    w.WriteEndObject()
    w.WriteStartArray("frontier")
    for s in outcome.Frontier do
        simObj s
    w.WriteEndArray()
    match outcome.Plan with
    | Some p ->
        w.WriteStartObject("plan")
        w.WriteNumber("bound_ms", p.Bound)
        w.WriteNumber("allowed_lateness_ms", p.Lateness)
        w.WriteString("reason", p.Reason)
        w.WritePropertyName("simulation")
        simObj p.Sim
        w.WriteStartArray("holders")
        for (name, ms, share) in holders loaded.KeyNames p.Sim opts.Top do
            w.WriteStartObject()
            w.WriteString("partition", name)
            w.WriteNumber("held_ms", ms)
            w.WriteNumber("share_pct", share)
            w.WriteEndObject()
        w.WriteEndArray()
        w.WriteEndObject()
    | None -> w.WriteNull("plan")
    match outcome.Failure with
    | Some f -> w.WriteString("failure", f)
    | None -> w.WriteNull("failure")
    w.WriteString("verdict", (if outcome.Plan.IsSome then "PASS" else "FAIL"))
    w.WriteEndObject()
    w.Flush()
    stdout.WriteByte(byte '\n')

// ---------------------------------------------------------------------------
// Command line
// ---------------------------------------------------------------------------

let usage =
    """usage: EventTimeWatermarkPlanner <events.jsonl|events.csv|-> [options]

Replays recorded events through a bounded out of orderness watermark and tumbling
windows, then picks the watermark bound and allowed lateness for your targets.

  --format jsonl|csv        input format (default: from the file extension, else jsonl)
  --key FIELD               partition or source field, dotted path for JSONL (default partition)
  --no-key                  treat the whole input as one partition
  --event-time FIELD        event time field (default event_time)
  --ingest-time FIELD       arrival or broker time field (default ingest_time)
  --event-unit ms|s|us|ns   unit for numeric event times (default ms)
  --ingest-unit ms|s|us|ns  unit for numeric ingest times (default ms)
  --window DURATION         tumbling window size (default 1m)
  --target-drop RATE        max fraction of events dropped as late (default 0.001)
  --emit-interval DURATION  periodic watermark interval, 0 for per event (default 200ms)
  --idle-timeout DURATION   drop silent partitions from the watermark (default off)
  --bounds LIST             extra bounds to simulate, comma separated, e.g. 2s,10s
  --max-latency DURATION    p99 window fire latency target
  --max-lateness DURATION   state budget: largest allowed lateness you accept
  --future-tolerance DUR    flag event times this far ahead of ingest (default 5s)
  --max-bad-rate RATE       fail if more than this fraction of records is bad (default 0.001)
  --top N                   holder partitions to print (default 10)
  --json                    machine readable output

exit codes: 0 plan found, 1 targets cannot be met, 2 usage or input error"""

let parseUnit (name: string) (s: string) =
    match s.ToLowerInvariant() with
    | "ms" -> Millis
    | "s" -> Seconds
    | "us" -> Micros
    | "ns" -> Nanos
    | _ -> raise (UsageError(sprintf "%s: unknown unit '%s' (use ms, s, us or ns)" name s))

let parseRate (name: string) (s: string) =
    match Double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture) with
    | true, v when v >= 0.0 && v < 1.0 -> v
    | _ -> raise (UsageError(sprintf "%s: expected a fraction in [0, 1), got '%s'" name s))

let parseArgs (argv: string[]) : Options =
    let mutable input = None
    let mutable format = None
    let mutable opts =
        { Input = ""
          Format = ""
          KeyField = Some "partition"
          EventField = "event_time"
          IngestField = "ingest_time"
          EventUnit = Millis
          IngestUnit = Millis
          Window = 60000L
          TargetDrop = 0.001
          EmitInterval = 200L
          IdleTimeout = 0L
          ExtraBounds = []
          MaxLatency = None
          MaxLateness = None
          MaxBadRate = 0.001
          FutureTolerance = 5000L
          Json = false
          Top = 10 }
    let i = ref 0
    let next (flag: string) =
        i.Value <- i.Value + 1
        if i.Value >= argv.Length then raise (UsageError(sprintf "%s needs a value" flag))
        argv.[i.Value]
    while i.Value < argv.Length do
        let a = argv.[i.Value]
        match a with
        | "-h"
        | "--help" -> raise (UsageError "")
        | "--format" -> format <- Some((next a).ToLowerInvariant())
        | "--key" -> opts <- { opts with KeyField = Some(next a) }
        | "--no-key" -> opts <- { opts with KeyField = None }
        | "--event-time" -> opts <- { opts with EventField = next a }
        | "--ingest-time" -> opts <- { opts with IngestField = next a }
        | "--event-unit" -> opts <- { opts with EventUnit = parseUnit a (next a) }
        | "--ingest-unit" -> opts <- { opts with IngestUnit = parseUnit a (next a) }
        | "--window" -> opts <- { opts with Window = parseDuration a (next a) }
        | "--target-drop" -> opts <- { opts with TargetDrop = parseRate a (next a) }
        | "--emit-interval" -> opts <- { opts with EmitInterval = parseDuration a (next a) }
        | "--idle-timeout" -> opts <- { opts with IdleTimeout = parseDuration a (next a) }
        | "--bounds" ->
            let list =
                (next a).Split(',', StringSplitOptions.RemoveEmptyEntries ||| StringSplitOptions.TrimEntries)
                |> Array.map (parseDuration a)
                |> Array.toList
            opts <- { opts with ExtraBounds = opts.ExtraBounds @ list }
        | "--max-latency" -> opts <- { opts with MaxLatency = Some(parseDuration a (next a)) }
        | "--max-lateness" -> opts <- { opts with MaxLateness = Some(parseDuration a (next a)) }
        | "--future-tolerance" -> opts <- { opts with FutureTolerance = parseDuration a (next a) }
        | "--max-bad-rate" -> opts <- { opts with MaxBadRate = parseRate a (next a) }
        | "--top" ->
            match Int32.TryParse(next a) with
            | true, v when v > 0 -> opts <- { opts with Top = v }
            | _ -> raise (UsageError "--top needs a positive integer")
        | "--json" -> opts <- { opts with Json = true }
        | s when s.StartsWith("--") -> raise (UsageError(sprintf "unknown option %s" s))
        | s ->
            match input with
            | None -> input <- Some s
            | Some _ -> raise (UsageError(sprintf "unexpected extra argument '%s'" s))
        i.Value <- i.Value + 1
    let inputPath =
        match input with
        | Some p -> p
        | None -> raise (UsageError "missing input file (use - for stdin)")
    let fmt =
        match format with
        | Some f -> f
        | None -> if inputPath.EndsWith(".csv", StringComparison.OrdinalIgnoreCase) then "csv" else "jsonl"
    if opts.Window <= 0L then raise (UsageError "--window must be positive")
    if opts.ExtraBounds |> List.exists (fun b -> b < 0L) then raise (UsageError "--bounds must not be negative")
    { opts with Input = inputPath; Format = fmt }

/// Event and ingest timestamps should live on the same clock scale. A ratio far
/// from 1 almost always means one field is in seconds and the other in millis.
let checkUnits (evs: Event[]) =
    if evs.Length > 0 then
        let ts = evs |> Array.map (fun e -> abs e.Ts)
        let ing = evs |> Array.map (fun e -> abs e.Ingest)
        Array.sortInPlace ts
        Array.sortInPlace ing
        let a = float (quantile ts 0.5)
        let b = float (quantile ing 0.5)
        if a > 0.0 && b > 0.0 && (a / b > 50.0 || b / a > 50.0) then
            raise (
                InputError(
                    sprintf
                        "event time median %s and ingest time median %s differ by more than 50x; check --event-unit and --ingest-unit"
                        (formatInstant (int64 a))
                        (formatInstant (int64 b))
                )
            )

[<EntryPoint>]
let main argv =
    try
        let opts = parseArgs argv
        let loaded = loadEvents opts
        let st = loaded.Stats
        if st.Records = 0 then raise (InputError "no records in input")
        let badRate = float st.Bad / float st.Records
        if badRate > opts.MaxBadRate then
            raise (
                InputError(
                    sprintf
                        "%d of %d records are bad (%s), above --max-bad-rate. First problems:\n  %s"
                        st.Bad
                        st.Records
                        (formatPct (badRate * 100.0))
                        (String.Join("\n  ", st.BadSamples))
                )
            )
        if loaded.Events.Length = 0 then raise (InputError "no usable events in input")
        let evs = loaded.Events
        checkUnits evs
        // Arrival order: ingest time, then input order for ties. Stable and deterministic.
        Array.sortInPlaceWith
            (fun (a: Event) (b: Event) ->
                let c = compare a.Ingest b.Ingest
                if c <> 0 then c else compare a.Seq b.Seq)
            evs
        let prof = buildProfile evs loaded.KeyNames opts.FutureTolerance
        let outcome = plan evs loaded.KeyNames.Length opts prof
        if opts.Json then writeJson opts loaded prof outcome else writeText opts loaded prof outcome
        if outcome.Plan.IsSome then ExitOk else ExitInfeasible
    with
    | UsageError msg ->
        if msg <> "" then eprintfn "error: %s\n" msg
        eprintfn "%s" usage
        ExitBadInput
    | InputError msg ->
        eprintfn "error: %s" msg
        ExitBadInput
    | :? IOException as ex ->
        eprintfn "error: %s" ex.Message
        ExitBadInput
