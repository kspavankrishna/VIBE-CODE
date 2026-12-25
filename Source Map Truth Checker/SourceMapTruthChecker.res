// Command line entry point. See README.md for usage.

@val @scope("process") external argv: array<string> = "argv"
@val @scope("process") external cwd: unit => string = "cwd"
@set external setExitCode: (Nullable.t<'a>, int) => unit = "exitCode"
@val external process: Nullable.t<{..}> = "process"
@module("node:fs") external readDescriptor: (int, string) => string = "readFileSync"
@module("node:fs") external writeFile: (string, string) => unit = "writeFileSync"

exception UsageError(string)

let usage = `Usage:
  check  <file or folder>...  [--public] [--require-maps] [--strict] [--sources DIR] [--json]
  repair <file>  --out MAP    [--sources DIR]
  trace  <file or folder>...  [--stack FILE] [--sources DIR]

Exit codes: 0 clean, 1 findings or nothing resolved, 2 usage or read error`

type arguments = {
  mutable command: string,
  paths: array<string>,
  mutable isPublic: bool,
  mutable requireMaps: bool,
  mutable strict: bool,
  mutable json: bool,
  mutable sources: string,
  mutable out: option<string>,
  mutable stack: option<string>,
}

let parseArguments = (list: array<string>): arguments => {
  let parsed = {
    command: "",
    paths: [],
    isPublic: false,
    requireMaps: false,
    strict: false,
    json: false,
    sources: cwd(),
    out: None,
    stack: None,
  }
  let at = ref(0)
  let value = flag => {
    at := at.contents + 1
    switch list[at.contents] {
    | Some(next) if !(next->String.startsWith("--")) => next
    | _ => throw(UsageError(`${flag} needs a value`))
    }
  }
  while at.contents < Array.length(list) {
    switch list->Array.getUnsafe(at.contents) {
    | "--public" => parsed.isPublic = true
    | "--require-maps" => parsed.requireMaps = true
    | "--strict" => parsed.strict = true
    | "--json" => parsed.json = true
    | "--sources" => parsed.sources = value("--sources")
    | "--out" => parsed.out = Some(value("--out"))
    | "--stack" => parsed.stack = Some(value("--stack"))
    | flag if flag->String.startsWith("--") => throw(UsageError(`unknown option ${flag}`))
    | word if parsed.command == "" => parsed.command = word
    | path => parsed.paths->Array.push(path)
    }
    at := at.contents + 1
  }
  parsed
}

let severityText = (severity: MapInspection.severity) =>
  switch severity {
  | Fail => "error"
  | Warn => "warning"
  | Note => "note"
  }

let verdictText = (verdict: MapInspection.verdict) =>
  switch verdict {
  | Faithful => "faithful"
  | Shifted => "shifted"
  | Mismatched => "mismatched"
  | Unproven => "unproven"
  | Unmapped => "unmapped"
  }

let tally = (inspection: MapInspection.inspection): (int, int) =>
  switch inspection.evidence {
  | None => (0, 0)
  | Some({generated, analysis}) if inspection.verdict == Mismatched =>
    let total = Array.length(analysis.anchors)
    (
      MapAlignment.countMatches(generated, analysis.anchors, 0, total - 1, MapAlignment.zero),
      total,
    )
  | Some({analysis}) => (
      analysis.regions->Array.reduce(0, (n, r) =>
        MapInspection.isExplained(r.status) ? n + r.matched : n
      ),
      Array.length(analysis.anchors),
    )
  }

let regionJson = (analysis: MapAlignment.analysis, r: MapAlignment.region): JSON.t => {
  let number = n => JSON.Number(Int.toFloat(n))
  let position = i => {
    let a = analysis.anchors->Array.getUnsafe(i)
    JSON.Object(dict{"line": number(a.line + 1), "column": number(a.col + 1)})
  }
  let (status, by) = switch r.status {
  | Aligned => ("aligned", MapAlignment.zero)
  | Drifted(by) => ("drifted", by)
  | Contradicted => ("contradicted", MapAlignment.zero)
  | Thin => ("thin", MapAlignment.zero)
  }
  JSON.Object(
    dict{
      "status": JSON.String(status),
      "from": position(r.firstAnchor),
      "to": position(r.lastAnchor),
      "lines": number(by.lines),
      "columns": number(by.cols),
      "words": number(r.anchors),
      "agree": number(r.matched),
    },
  )
}

let inspectionJson = (inspection: MapInspection.inspection): JSON.t => {
  let (agree, words) = tally(inspection)
  JSON.Object(
    dict{
      "file": JSON.String(inspection.path),
      "map": inspection.mapPath->Option.mapOr(JSON.Null, p => JSON.String(p)),
      "verdict": JSON.String(verdictText(inspection.verdict)),
      "words": JSON.Number(Int.toFloat(words)),
      "agree": JSON.Number(Int.toFloat(agree)),
      "regions": JSON.Array(
        switch inspection.evidence {
        // Regions of a mismatched map are noise.
        | Some({analysis}) if inspection.verdict != Mismatched =>
          analysis.regions->Array.map(r => regionJson(analysis, r))
        | _ => []
        },
      ),
      "findings": JSON.Array(
        inspection.findings->Array.map(f => JSON.Object(
          dict{
            "severity": JSON.String(severityText(f.severity)),
            "code": JSON.String(f.code),
            "message": JSON.String(f.message),
          },
        )),
      ),
    },
  )
}

let discoverOrThrow = (paths: array<string>): array<string> => {
  if Array.length(paths) == 0 {
    throw(UsageError("give at least one file or folder"))
  }
  switch BundleFiles.discover(paths) {
  | Ok(files) => files
  | Error(message) => throw(UsageError(message))
  }
}

let optionsOf = (arguments: arguments): MapInspection.options => {
  isPublic: arguments.isPublic,
  requireMaps: arguments.requireMaps,
  sourceRoot: arguments.sources,
}

let runCheck = (arguments: arguments): int => {
  let files = discoverOrThrow(arguments.paths)
  if Array.length(files) == 0 {
    // An empty folder in CI is a broken build step, not a pass.
    throw(UsageError("no .js, .mjs, .cjs or .css files found"))
  }
  let options = optionsOf(arguments)
  // Evidence for a large build does not fit in memory at once, so keep only what is printed.
  let failures = ref(0)
  let warnings = ref(0)
  let json = []
  let slim = files->Array.map(path => {
    let inspection = MapInspection.inspectFile(path, options)
    let rendered = arguments.json ? Some(inspectionJson(inspection)) : None
    (tally(inspection), rendered, {...inspection, evidence: None})
  })
  let shared = MapInspection.withSharedMaps(slim->Array.map(((_, _, i)) => i))
  shared->Array.forEachWithIndex((inspection, i) => {
    let ((agree, words), rendered, _) = slim->Array.getUnsafe(i)
    inspection.findings->Array.forEach(f =>
      switch f.severity {
      | Fail => failures := failures.contents + 1
      | Warn => warnings := warnings.contents + 1
      | Note => ()
      }
    )
    switch rendered {
    | Some(Object(object)) =>
      // Findings may have grown since the evidence was rendered.
      switch inspectionJson(inspection) {
      | Object(latest) =>
        object->Dict.set("findings", latest->Dict.get("findings")->Option.getOr(JSON.Array([])))
      | _ => ()
      }
      json->Array.push(JSON.Object(object))
    | _ =>
      let score = words > 0 ? ` (${Int.toString(agree)}/${Int.toString(words)} words)` : ""
      Console.log(`${verdictText(inspection.verdict)->String.padEnd(10, " ")} ${inspection.path}${score}`)
      inspection.findings->Array.forEach(f =>
        Console.log(`  ${severityText(f.severity)} ${f.code} ${f.message}`)
      )
    }
  })
  let failed = failures.contents > 0 || (arguments.strict && warnings.contents > 0)
  if arguments.json {
    Console.log(
      JSON.stringify(
        JSON.Object(
          dict{
            "ok": JSON.Boolean(!failed),
            "errors": JSON.Number(Int.toFloat(failures.contents)),
            "warnings": JSON.Number(Int.toFloat(warnings.contents)),
            "files": JSON.Array(json),
          },
        ),
        ~space=2,
      ),
    )
  } else {
    Console.log(
      `\n${MapInspection.plural(Array.length(files), "file")}, ${MapInspection.plural(
          failures.contents,
          "error",
        )}, ${MapInspection.plural(warnings.contents, "warning")}`,
    )
  }
  failed ? 1 : 0
}

let runRepair = (arguments: arguments): int =>
  switch (discoverOrThrow(arguments.paths), arguments.out) {
  | (_, None) => throw(UsageError("repair needs --out"))
  | ([path], Some(out)) =>
    let inspection = MapInspection.inspectFile(path, optionsOf(arguments))
    switch MapInspection.repair(inspection) {
    | Ok(text) =>
      writeFile(out, text)
      Console.log(`wrote ${out}, checked against ${path}`)
      if inspection.mapPath == None {
        Console.log("the file still carries its old inline map, point sourceMappingURL at the new one")
      }
      0
    | Error(reason) =>
      Console.error(`not repaired: ${reason}`)
      1
    }
  | _ => throw(UsageError("repair takes exactly one file"))
  }

let runTrace = (arguments: arguments): int => {
  let bundles = discoverOrThrow(arguments.paths)
  let options = optionsOf(arguments)
  let cache: Map.t<string, option<StackTrace.prepared>> = Map.make()
  let load = path =>
    switch cache->Map.get(path) {
    | Some(known) => known
    | None =>
      let prepared = MapInspection.inspectFile(path, options)->StackTrace.prepare
      cache->Map.set(path, prepared)
      prepared
    }
  let text = switch arguments.stack {
  | Some(path) => BundleFiles.readText(path)
  | None => readDescriptor(0, "utf8")
  }
  let resolved = ref(0)
  text
  ->String.replaceRegExp(/\r?\n$/, "")
  ->String.split("\n")
  ->Array.forEach(line => {
    let (rewritten, ok) = StackTrace.rewriteLine(line, bundles, load)
    if ok {
      resolved := resolved.contents + 1
    }
    Console.log(rewritten)
  })
  resolved.contents > 0 ? 0 : 1
}

let main = () => {
  let code = try {
    let arguments = parseArguments(argv->Array.slice(~start=2))
    switch arguments.command {
    | "check" => runCheck(arguments)
    | "repair" => runRepair(arguments)
    | "trace" => runTrace(arguments)
    | "" => throw(UsageError("missing command"))
    | other => throw(UsageError(`unknown command ${other}`))
    }
  } catch {
  | UsageError(message) =>
    Console.error(`${message}\n\n${usage}`)
    2
  | JsExn(error) =>
    Console.error(`error: ${error->JsExn.message->Option.getOr("unknown error")}`)
    2
  }
  process->setExitCode(code)
}

main()
