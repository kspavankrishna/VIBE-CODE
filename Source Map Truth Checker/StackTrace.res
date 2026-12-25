// Rewrites V8, Firefox and Safari stack traces through maps that have been checked first.

type frame = {
  raw: string,
  // Text before and after the url:line:column part.
  before: string,
  after: string,
  url: string,
  line: int,
  col: int,
}

let locationPattern = /^(.*?)((?:[a-zA-Z][a-zA-Z0-9+.-]*:\/\/|\/|[A-Za-z]:[\\/])?[^\s()@]+?):(\d+):(\d+)(\)?\s*)$/

let parseLine = (raw: string): option<frame> => {
  // Only frames: "at fn (url:1:2)", "at url:1:2", "fn@url:1:2".
  let isFrame = /^\s*at\s/->RegExp.test(raw) || raw->String.includes("@")
  switch isFrame ? locationPattern->RegExp.exec(raw) : None {
  | None => None
  | Some(found) =>
    switch found->RegExp.Result.matches {
    | [Some(before), Some(url), Some(line), Some(col), after] =>
      switch (Int.fromString(line), Int.fromString(col)) {
      | (Some(line), Some(col)) if line > 0 && col > 0 =>
        Some({raw, before, url, line, col, after: after->Option.getOr("")})
      | _ => None
      }
    | _ => None
    }
  }
}

let pathParts = url =>
  url
  ->String.replaceRegExp(/[?#].*$/, "")
  ->String.replaceRegExp(/^[a-zA-Z][a-zA-Z0-9+.-]+:\/\/[^\/]*/, "")
  ->String.replaceRegExp(/\\/g, "/")
  ->String.split("/")
  ->Array.filter(part => part != "" && part != ".")

let sharedSuffix = (a: array<string>, b: array<string>): int => {
  let lengthA = Array.length(a)
  let lengthB = Array.length(b)
  let n = ref(0)
  while (
    n.contents < lengthA &&
    n.contents < lengthB &&
    a->Array.getUnsafe(lengthA - 1 - n.contents) == b->Array.getUnsafe(lengthB - 1 - n.contents)
  ) {
    n := n.contents + 1
  }
  n.contents
}

type match = Found(string) | Ambiguous | Unknown

// The bundle whose path shares the longest tail with the URL. A tie is reported, never guessed.
let matchBundle = (url: string, bundles: array<string>): match => {
  let wanted = pathParts(url)
  let best = ref(0)
  let owner = ref(Unknown)
  bundles->Array.forEach(path => {
    let shared = sharedSuffix(wanted, pathParts(path))
    if shared > best.contents {
      best := shared
      owner := Found(path)
    } else if shared > 0 && shared == best.contents {
      owner := Ambiguous
    }
  })
  owner.contents
}

type prepared = {
  inspection: MapInspection.inspection,
  evidence: MapInspection.evidence,
  placed: array<MapAlignment.placed>,
  segments: array<SourceMapCodec.segment>,
}

let prepare = (inspection: MapInspection.inspection): option<prepared> =>
  inspection.evidence->Option.map(evidence => {
    let placed = MapAlignment.correct(evidence.map, evidence.generated, evidence.analysis)
    {inspection, evidence, placed, segments: placed->Array.map(p => p.segment)}
  })

type resolution =
  | Resolved({location: string, note: option<string>})
  | Unresolved(string)

let resolve = (prepared: prepared, line: int, col: int): resolution => {
  let {evidence, placed, segments, inspection} = prepared
  switch SourceMapCodec.findSegment(segments, line - 1, col - 1) {
  | -1 => Unresolved("no mapping here")
  | at =>
    let s = segments->Array.getUnsafe(at)
    if s.source < 0 {
      Unresolved("code added by the build, no source")
    } else {
      let location = `${evidence.map.sources->Array.getUnsafe(s.source)}:${MapInspection.place(
          s.origLine,
          s.origCol,
        )}`
      let region = evidence.analysis.regions[(placed->Array.getUnsafe(at)).region]
      let note = switch (inspection.verdict, region) {
      | (Mismatched, _) => Some("DO NOT TRUST: the map was made for different output")
      | (_, Some({status: Drifted(by)})) =>
        Some(`corrected: the map is off here, code is ${MapInspection.describeOffset(by)}`)
      | (_, Some({status: Contradicted})) => Some("DO NOT TRUST: the map disagrees with this code")
      | (Unproven, _) | (_, Some({status: Thin})) | (_, None) => Some("map not verified")
      | (_, Some({status: Aligned})) => None
      }
      Resolved({location, note})
    }
  }
}

// Returns the rewritten line and whether it was a frame that resolved.
let rewriteLine = (
  raw: string,
  bundles: array<string>,
  load: string => option<prepared>,
): (string, bool) =>
  switch parseLine(raw) {
  | None => (raw, false)
  | Some(frame) =>
    let keep = reason => (`${raw}  [${reason}]`, false)
    switch matchBundle(frame.url, bundles) {
    | Unknown => (raw, false)
    | Ambiguous => keep("several scanned files match this URL")
    | Found(path) =>
      switch load(path) {
      | None => keep("no usable map")
      | Some(prepared) =>
        switch resolve(prepared, frame.line, frame.col) {
        | Unresolved(reason) => keep(reason)
        | Resolved({location, note}) =>
          let suffix = note->Option.mapOr("", n => `  [${n}]`)
          (`${frame.before}${location}${frame.after}${suffix}`, true)
        }
      }
    }
  }
