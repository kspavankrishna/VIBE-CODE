// Turns one generated file and its map into a verdict and a list of findings.

type severity = Fail | Warn | Note

type finding = {severity: severity, code: string, message: string}

type verdict =
  // The map describes this file.
  | Faithful
  // The map describes this file after text was inserted or removed. repair can fix it.
  | Shifted
  // The map was made for different output.
  | Mismatched
  // There is a map but too little evidence to judge it.
  | Unproven
  // There is no usable map.
  | Unmapped

type evidence = {
  map: SourceMapCodec.decodedMap,
  generated: SourceText.t,
  originals: array<option<SourceText.t>>,
  analysis: MapAlignment.analysis,
}

type inspection = {
  path: string,
  mapPath: option<string>,
  verdict: verdict,
  findings: array<finding>,
  evidence: option<evidence>,
}

type options = {
  isPublic: bool,
  requireMaps: bool,
  sourceRoot: string,
}

// A build edited after bundling drifts in a few places. More distinct regions than this per
// thousand anchors means the two files merely resemble each other.
let maxRegionsPerThousandAnchors = 5.

let minimumRegionAllowance = 8

let minimumTrustedShare = 0.7

let isExplained = (status: MapAlignment.status) =>
  switch status {
  | Aligned | Drifted(_) => true
  | Contradicted | Thin => false
  }

let judge = (analysis: MapAlignment.analysis): verdict => {
  let total = Array.length(analysis.anchors)
  let sum = pick =>
    analysis.regions->Array.reduce(0, (n, r: MapAlignment.region) =>
      pick(r.status) ? n + r.anchors : n
    )
  let explained = sum(isExplained)
  let contradicted = sum(status => status == MapAlignment.Contradicted)
  let drifted = analysis.regions->Array.some(r =>
    switch r.status {
    | Drifted(_) => true
    | _ => false
    }
  )
  let allowance = Math.max(
    Int.toFloat(minimumRegionAllowance),
    Int.toFloat(total) /. 1000. *. maxRegionsPerThousandAnchors,
  )
  if explained == 0 && contradicted == 0 {
    Unproven
  } else if (
    Int.toFloat(explained) < minimumTrustedShare *. Int.toFloat(explained + contradicted) ||
      Int.toFloat(Array.length(analysis.regions)) > allowance
  ) {
    Mismatched
  } else if drifted {
    Shifted
  } else {
    Faithful
  }
}

let place = (line, col) => `${Int.toString(line + 1)}:${Int.toString(col + 1)}`

let plural = (n, one) => `${Int.toString(n)} ${one}${n == 1 ? "" : "s"}`

let describeOffset = (by: MapAlignment.offset): string => {
  let part = (n, unit, positive, negative) =>
    n == 0 ? None : Some(`${plural(Math.Int.abs(n), unit)} ${n > 0 ? positive : negative}`)
  [part(by.lines, "line", "down", "up"), part(by.cols, "column", "right", "left")]
  ->Array.keepSome
  ->Array.join(" and ")
}

let shiftedPlace = (a: MapAlignment.anchor, by: MapAlignment.offset) => (
  a.line + by.lines,
  a.col + by.cols,
)

// Names the stretch of output where the text was inserted or removed.
let describeCause = (evidence: evidence, index: int): string => {
  let {analysis, generated} = evidence
  let anchorAt = i => analysis.anchors->Array.getUnsafe(i)
  let region = analysis.regions->Array.getUnsafe(index)
  let by = MapAlignment.offsetOfStatus(region.status)->Option.getOr(MapAlignment.zero)
  let (endLine, endCol) = shiftedPlace(anchorAt(region.firstAnchor), by)
  switch index > 0 ? analysis.regions[index - 1] : None {
  | None =>
    `starts at the top of the file, which now begins with ${JSON.stringify(
        String(SourceText.excerpt(generated.text, 0, 60)),
      )}`
  | Some(previous) =>
    let before = MapAlignment.offsetOfStatus(previous.status)->Option.getOr(MapAlignment.zero)
    let (startLine, startCol) = shiftedPlace(anchorAt(previous.lastAnchor), before)
    let start = Math.Int.max(0, generated->SourceText.offsetOf(startLine, startCol))
    `text changed between ${place(startLine, startCol)} and ${place(
        endLine,
        endCol,
      )}, near ${JSON.stringify(String(SourceText.excerpt(generated.text, start, 60)))}`
  }
}

let regionSpan = (analysis: MapAlignment.analysis, r: MapAlignment.region): string => {
  let from = analysis.anchors->Array.getUnsafe(r.firstAnchor)
  let to = analysis.anchors->Array.getUnsafe(r.lastAnchor)
  `${place(from.line, from.col)} to ${place(to.line, to.col)}`
}

let shareText = (r: MapAlignment.region) =>
  `${Int.toString(r.matched)} of ${Int.toString(r.anchors)} words agree`

let maxReportedRegions = 10

// Every region is in the JSON output. The text output stays readable.
let capped = (findings: array<finding>): array<finding> => {
  let extra = Array.length(findings) - maxReportedRegions
  extra <= 0
    ? findings
    : [
        ...findings->Array.slice(~start=0, ~end=maxReportedRegions),
        {severity: Fail, code: "A001", message: `and ${plural(extra, "more region")} like these`},
      ]
}

let alignmentFindings = (evidence: evidence, verdict: verdict): array<finding> => {
  let {analysis} = evidence
  let total = Array.length(analysis.anchors)
  switch verdict {
  | Mismatched =>
    let still = MapAlignment.countMatches(
      evidence.generated,
      analysis.anchors,
      0,
      total - 1,
      MapAlignment.zero,
    )
    [
      {
        severity: Fail,
        code: "A002",
        message: `the map does not describe this file built from these sources: only ${Int.toString(still)} of ${Int.toString(
            total,
          )} words are where it says and no small set of shifts explains the rest. Rebuild the file and its map together`,
      },
    ]
  | Unproven => [
      {
        severity: Note,
        code: "A003",
        message: `only ${plural(
            total,
            "comparable word",
          )} between the map and the file, too few to judge it`,
      },
    ]
  | _ =>
    analysis.regions
    ->Array.mapWithIndex((r, i) =>
      switch r.status {
      | Drifted(by) =>
        Some({
          severity: Fail,
          code: "A001",
          message: `mapped positions ${regionSpan(
              analysis,
              r,
            )} are really ${describeOffset(by)} (${shareText(r)} after the shift): ${describeCause(
              evidence,
              i,
            )}`,
        })
      | Contradicted =>
        Some({
          severity: Int.toFloat(r.anchors) >= 0.1 *. Int.toFloat(total) ? Fail : Warn,
          code: "A002",
          message: `mapped positions ${regionSpan(
              analysis,
              r,
            )} match nothing nearby (${shareText(r)})`,
        })
      | Aligned | Thin => None
      }
    )
    ->Array.keepSome
    ->capped
  }
}

let isThirdParty = source => /(^|\/)node_modules\/|^webpack\/|\/webpack\/|^\0/->RegExp.test(source)

let isAbsoluteLocal = source =>
  /^(file:\/\/|[A-Za-z]:[\\/]|\/(Users|home|root|var|tmp|private|builds|build|workspace|opt|app|github)\/)/
  ->RegExp.test(source)

let kilobytes = characters => `${Int.toString((characters + 1023) / 1024)} KB`

let exposureFindings = (
  map: SourceMapCodec.decodedMap,
  located: BundleFiles.located,
  options: options,
): array<finding> => {
  let files = ref(0)
  let characters = ref(0)
  map.sources->Array.forEachWithIndex((source, i) =>
    switch map.sourcesContent[i] {
    | Some(Some(text)) if !isThirdParty(source) =>
      files := files.contents + 1
      characters := characters.contents + String.length(text)
    | _ => ()
    }
  )
  let reach = switch located {
  | Inline(_) => "inside the file itself"
  | Unlinked(_) => "in an unlinked map that anyone can request by adding .map to the URL"
  | _ => "in the linked map"
  }
  let absolute = map.sources->Array.filter(isAbsoluteLocal)
  [
    files.contents > 0
      ? Some({
          severity: options.isPublic ? Fail : Note,
          code: "P001",
          message: `full text of ${plural(files.contents, "first party source")} (${kilobytes(
              characters.contents,
            )}) ships ${reach}`,
        })
      : None,
    absolute->Array.length > 0
      ? Some({
          severity: Warn,
          code: "P002",
          message: `${plural(
              Array.length(absolute),
              "source path",
            )} from the build machine, for example ${absolute->Array.getUnsafe(0)}`,
        })
      : None,
  ]->Array.keepSome
}

let minimumCoarseGap = 1000

let minimumCoarseCalls = 100

// Minified code mapped by one segment per line sends every frame on that line to one place.
let coarseFinding = (map: SourceMapCodec.decodedMap, generated: SourceText.t): option<finding> => {
  let worst = ref(None)
  let worstCalls = ref(0)
  let segments = map.segments
  segments->Array.forEachWithIndex((s, i) => {
    let start = s.source < 0 ? -1 : generated->SourceText.offsetOf(s.genLine, s.genCol)
    if start >= 0 {
      let end = switch segments[i + 1] {
      | Some(next) if next.genLine == s.genLine =>
        generated->SourceText.offsetOf(next.genLine, next.genCol)
      | _ => generated.lineEnds->Array.getUnsafe(s.genLine)
      }
      if end - start >= minimumCoarseGap {
        // Calls, not length: a long string literal or base64 blob is one token and is fine.
        let calls = ref(0)
        for at in start to end - 1 {
          if String.charCodeAtUnsafe(generated.text, at) == 40 {
            calls := calls.contents + 1
          }
        }
        if calls.contents > worstCalls.contents {
          worstCalls := calls.contents
          worst := Some((s, end - start))
        }
      }
    }
  })
  switch worst.contents {
  | Some((s, gap)) if worstCalls.contents >= minimumCoarseCalls =>
    Some({
      severity: Warn,
      code: "M014",
      message: `${Int.toString(gap)} characters from ${place(
          s.genLine,
          s.genCol,
        )} hold about ${Int.toString(
          worstCalls.contents,
        )} calls but share one mapping, so every frame there resolves to the same line`,
    })
  | _ => None
  }
}

let positionFindings = (
  map: SourceMapCodec.decodedMap,
  generated: SourceText.t,
  originals: array<option<SourceText.t>>,
): array<finding> => {
  let outsideGenerated = ref(0)
  let outsideOriginal = ref(0)
  let firstGenerated = ref("")
  let firstOriginal = ref("")
  map.segments->Array.forEach(s => {
    if generated->SourceText.offsetOf(s.genLine, s.genCol) < 0 {
      if outsideGenerated.contents == 0 {
        firstGenerated := place(s.genLine, s.genCol)
      }
      outsideGenerated := outsideGenerated.contents + 1
    }
    if s.source >= 0 {
      switch originals->Array.getUnsafe(s.source) {
      | Some(original) if original->SourceText.offsetOf(s.origLine, s.origCol) < 0 =>
        if outsideOriginal.contents == 0 {
          firstOriginal :=
            `${map.sources->Array.getUnsafe(s.source)}:${place(s.origLine, s.origCol)}`
        }
        outsideOriginal := outsideOriginal.contents + 1
      | _ => ()
      }
    }
  })
  [
    outsideGenerated.contents > 0
      ? Some({
          severity: Warn,
          code: "M005",
          message: `${plural(
              outsideGenerated.contents,
              "mapping",
            )} outside the generated file, first at ${firstGenerated.contents}`,
        })
      : None,
    outsideOriginal.contents > 0
      ? Some({
          severity: Warn,
          code: "M006",
          message: `${plural(
              outsideOriginal.contents,
              "mapping",
            )} outside the original source, first at ${firstOriginal.contents}`,
        })
      : None,
  ]->Array.keepSome
}

let chainFindings = (map: SourceMapCodec.decodedMap): array<finding> => {
  let unchained =
    map.sources->Array.filterWithIndex((source, i) =>
      !isThirdParty(source) &&
      switch map.sourcesContent[i] {
      | Some(Some(text)) =>
        BundleFiles.findMagicComment(text, "sourceMappingURL")->Option.isSome
      | _ => false
      }
    )
  switch unchained[0] {
  | Some(example) => [
      {
        severity: Warn,
        code: "M013",
        message: `${plural(
            Array.length(unchained),
            "source",
          )} of this map had a map of its own that the bundler ignored, for example ${example}. Frames stop at intermediate output`,
      },
    ]
  | None => []
  }
}

let problemFinding = (problem: SourceMapCodec.decodeProblem): finding =>
  switch problem {
  | Unreadable(reason) => {severity: Fail, code: "M001", message: `map is not readable: ${reason}`}
  | BadVersion(found) => {
      severity: Fail,
      code: "M002",
      message: `map version is ${found}, only 3 is supported`,
    }
  | BadField(reason) => {severity: Fail, code: "M002", message: `map is malformed: ${reason}`}
  | BadMappings({line, offset, reason}) => {
      severity: Fail,
      code: "M003",
      message: `mappings are corrupt at character ${Int.toString(
          offset,
        )}, generated line ${Int.toString(line + 1)}: ${reason}`,
    }
  | IndexOutOfRange({kind, count, firstLine, firstCol}) => {
      severity: Fail,
      code: "M004",
      message: `${plural(count, "mapping")} with a ${kind} index past the end of the list, first at ${place(
          firstLine,
          firstCol,
        )}`,
    }
  }

let normalizeId = id => id->String.toLowerCase->String.replaceRegExp(/[^0-9a-f]/g, "")

let inspectMap = (
  ~path: string,
  ~text: string,
  ~mapText: string,
  ~mapPath: option<string>,
  ~located: BundleFiles.located,
  ~options: options,
): inspection => {
  let language = SourceText.languageOf(path)
  switch SourceMapCodec.decode(mapText) {
  | Error(problem) => {
      path,
      mapPath,
      verdict: Unmapped,
      findings: [problemFinding(problem)],
      evidence: None,
    }
  | Ok((map, problems)) =>
    let base = BundleFiles.dirname(mapPath->Option.getOr(path))
    let missing = ref(0)
    let used = Set.make()
    map.segments->Array.forEach(s => used->Set.add(s.source))
    let originals = map.sources->Array.mapWithIndex((source, i) => {
      let content = switch map.sourcesContent->Array.getUnsafe(i) {
      | Some(text) => Some(text)
      | None if used->Set.has(i) =>
        BundleFiles.readSource(~root=options.sourceRoot, ~base, source)
      | None => None
      }
      if content == None && used->Set.has(i) {
        missing := missing.contents + 1
      }
      content->Option.map(text =>
        SourceText.make(
          text->String.startsWith("\uFEFF") ? text->String.slice(~start=1) : text,
          SourceText.languageOf(source),
        )
      )
    })
    let generated = SourceText.make(text, language)
    let analysis = MapAlignment.analyse(map, generated, originals)
    let evidence = {map, generated, originals, analysis}
    let verdict = judge(analysis)
    let layoutIsKnown = verdict != Shifted && verdict != Mismatched
    let idFindings = switch (
      BundleFiles.findMagicComment(text, "debugId"),
      map.debugId,
    ) {
    | (Some({url: fileId}), Some(mapId)) if normalizeId(fileId) != normalizeId(mapId) => [
        {
          severity: Fail,
          code: "M010",
          message: `debug ID of the file (${fileId}) is not the one in the map (${mapId}), they come from different builds`,
        },
      ]
    | _ => []
    }
    let missingFindings =
      missing.contents > 0
        ? [
            {
              severity: Warn,
              code: "M007",
              message: `${plural(
                  missing.contents,
                  "used source",
                )} neither embedded in the map nor found under the source root, so that part is unchecked`,
            },
          ]
        : []
    {
      path,
      mapPath,
      verdict,
      findings: [
        problems->Array.map(problemFinding),
        idFindings,
        alignmentFindings(evidence, verdict),
        // A map that is known to be off would only repeat itself here.
        layoutIsKnown ? positionFindings(map, generated, originals) : [],
        missingFindings,
        chainFindings(map),
        layoutIsKnown ? coarseFinding(map, generated)->Option.mapOr([], f => [f]) : [],
        exposureFindings(map, located, options),
      ]->Array.flat,
      evidence: Some(evidence),
    }
  }
}

let inspectFile = (path: string, options: options): inspection => {
  let unmapped = findings => {path, mapPath: None, verdict: Unmapped, findings, evidence: None}
  switch BundleFiles.readText(path) {
  | exception JsExn(error) =>
    unmapped([
      {
        severity: Fail,
        code: "M001",
        message: `cannot read the file: ${error->JsExn.message->Option.getOr("unknown error")}`,
      },
    ])
  | text =>
    let reference = BundleFiles.findMagicComment(text, "sourceMappingURL")
    let located = BundleFiles.locateMap(path, reference)
    let inspect = (mapText, mapPath) =>
      inspectMap(~path, ~text, ~mapText, ~mapPath, ~located, ~options)
    let result = switch located {
    | Inline(mapText) => inspect(mapText, None)
    | Referenced(mapPath) | Unlinked(mapPath) =>
      switch BundleFiles.readText(mapPath) {
      | exception JsExn(error) =>
        unmapped([
          {
            severity: Fail,
            code: "M001",
            message: `cannot read ${mapPath}: ${error
              ->JsExn.message
              ->Option.getOr("unknown error")}`,
          },
        ])
      | mapText => inspect(mapText, Some(mapPath))
      }
    | Missing(target) =>
      unmapped([
        {severity: Fail, code: "M008", message: `sourceMappingURL points at ${target}, which is not there`},
      ])
    | Remote(url) =>
      unmapped([
        {severity: Note, code: "M008", message: `map lives at ${url} and is not checked, nothing is downloaded`},
      ])
    | BadInline(reason) => unmapped([{severity: Fail, code: "M001", message: reason}])
    | NoMap =>
      unmapped([
        {
          severity: options.requireMaps ? Fail : Note,
          code: "M012",
          message: "no source map",
        },
      ])
    }
    switch reference {
    | Some({followedByCode: true}) => {
        ...result,
        findings: [
          {
            severity: Warn,
            code: "M009",
            message: "code follows the sourceMappingURL comment, so some tools ignore the map. Something was appended after the build",
          },
          ...result.findings,
        ],
      }
    | _ => result
    }
  }
}

// Two files cannot share one map. It happens when an output name is reused between builds.
let withSharedMaps = (inspections: array<inspection>): array<inspection> => {
  let owners: Map.t<string, array<string>> = Map.make()
  inspections->Array.forEach(i =>
    switch i.mapPath {
    | Some(mapPath) =>
      switch owners->Map.get(mapPath) {
      | Some(list) => list->Array.push(i.path)
      | None => owners->Map.set(mapPath, [i.path])
      }
    | None => ()
    }
  )
  let verdicts = Map.fromArray(inspections->Array.map(i => (i.path, i.verdict)))
  inspections->Array.map(i =>
    switch i.mapPath->Option.flatMap(mapPath => owners->Map.get(mapPath)) {
    | Some(list) if Array.length(list) > 1 => {
        ...i,
        findings: [
          ...i.findings,
          {
            // Identical copies of one file can share a map without harm.
            severity: list->Array.every(p => verdicts->Map.get(p) == Some(Faithful)) ? Note : Fail,
            code: "M011",
            message: `shares its map with ${list->Array.filter(p => p != i.path)->Array.join(", ")}`,
          },
        ],
      }
    | _ => i
    }
  )
}

// Rewrites the mappings and then puts the result through the same analysis. A repair that does not
// come out clean is refused.
let repair = (inspection: inspection): result<string, string> =>
  switch (inspection.verdict, inspection.evidence) {
  | (Shifted, Some({map, generated, originals, analysis})) =>
    if inspection.findings->Array.some(f => f.code == "M010") {
      Error("the debug IDs differ, so this map belongs to another build")
    } else {
      let segments =
        MapAlignment.correct(map, generated, analysis)->Array.map(p => p.segment)
      let again = MapAlignment.analyse({...map, segments}, generated, originals)
      if judge(again) == Faithful && again.regions->Array.every(r => r.status == Aligned) {
        Ok(SourceMapCodec.encodeMap(map, segments))
      } else {
        Error("the shifted map still disagrees with the file, rebuild instead")
      }
    }
  | (Faithful, _) => Error("the map already matches the file, nothing to repair")
  | (Mismatched, _) => Error("the map was made for different output, rebuild instead")
  | (Unproven, _) => Error("too little evidence to repair safely")
  | (_, _) => Error("there is no usable map")
  }
