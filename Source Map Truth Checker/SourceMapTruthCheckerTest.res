// Offline tests with hand built maps. Run: node SourceMapTruthCheckerTest.res.mjs

@set external setExitCode: (Nullable.t<'a>, int) => unit = "exitCode"
@val external process: Nullable.t<{..}> = "process"

let failures = ref(0)
let passes = ref(0)

let expect = (name, condition) =>
  if condition {
    passes := passes.contents + 1
  } else {
    failures := failures.contents + 1
    Console.error(`FAIL ${name}`)
  }

let decodeError = text =>
  switch SourceMapCodec.decode(text) {
  | Error(problem) => MapInspection.problemFinding(problem).code
  | Ok((_, [])) => "ok"
  | Ok((_, problems)) => MapInspection.problemFinding(problems->Array.getUnsafe(0)).code
  }

let mapWith = mappings =>
  `{"version":3,"sources":["a.js"],"names":["x"],"mappings":${JSON.stringify(String(mappings))}}`

// VLQ and structure.
[0, 1, -1, 15, 16, -16, 1023, 2147483647, -2147483647, SourceMapCodec.minInt32]->Array.forEach(n => {
  let text = "A" ++ SourceMapCodec.encodeVlq(0) ++ "A" ++ SourceMapCodec.encodeVlq(n)
  let decoded = switch SourceMapCodec.decodeMappings(text) {
  | exception SourceMapCodec.MappingsError(_) => None
  | [s] => Some(s.origCol)
  | _ => None
  }
  expect(`vlq ${Int.toString(n)}`, n < 0 ? decoded == None : decoded == Some(n))
})
let sample = "AAAA,IAAIA;;AACJ,UAAQ"
expect(
  "mappings round trip",
  SourceMapCodec.encodeMappings(SourceMapCodec.decodeMappings(sample)) == sample,
)
expect("unsorted columns are sorted", {
  let s = SourceMapCodec.decodeMappings("UAAA,LAAA")
  s->Array.map(s => s.genCol) == [5, 10]
})
expect("two field segment", decodeError(mapWith("AA")) == "M003")
expect("cut short", decodeError(mapWith("AAAg")) == "M003")
expect("bad digit", decodeError(mapWith("AA!A")) == "M003")
expect("too wide", decodeError(mapWith("ggggggggA")) == "M003")
expect("negative column", decodeError(mapWith("DAAA")) == "M003")
expect("source index", decodeError(mapWith("ACAA")) == "M004")
expect("name index", decodeError(mapWith("AAAAC")) == "M004")
expect("version", decodeError(`{"version":2,"sources":[],"mappings":""}`) == "M002")
expect("not json", decodeError("<html>") == "M001")
expect("no mappings", decodeError(`{"version":3,"sources":[]}`) == "M002")
expect("xssi prefix", decodeError(")]}'\n" ++ mapWith("AAAA")) == "ok")
expect(
  "nested index map",
  decodeError(`{"version":3,"sections":[{"offset":{"line":0,"column":0},"map":{"version":3,"sections":[]}}]}`) ==
    "M002",
)
switch SourceMapCodec.decode(
  `{"version":3,"sections":[
    {"offset":{"line":0,"column":0},"map":${mapWith("AAAA,oBAAA")}},
    {"offset":{"line":0,"column":10},"map":${mapWith("AAAAA;EAAA")}}]}`,
) {
| Ok((map, [])) =>
  expect("sections keep their own space", map.sources == ["a.js", "a.js"])
  expect(
    "sections are placed and clipped",
    map.segments->Array.map(s => (s.genLine, s.genCol, s.source, s.name)) == [
        (0, 0, 0, -1),
        (0, 10, 1, 1),
        (1, 2, 1, -1),
      ],
  )
| _ => expect("sections decode", false)
}

// Comments and paths.
let commentUrl = text =>
  BundleFiles.findMagicComment(text, "sourceMappingURL")->Option.map(r => (r.url, r.followedByCode))
expect("line comment", commentUrl("a()\n//# sourceMappingURL=a.js.map\n") == Some(("a.js.map", false)))
expect("css comment", commentUrl("a{}\n/*# sourceMappingURL=a.css.map */") == Some(("a.css.map", false)))
expect(
  "code after",
  commentUrl("a()\n//# sourceMappingURL=a.js.map\ninject()") == Some(("a.js.map", true)),
)
expect(
  "debug id after is a comment",
  commentUrl("a()\n//# sourceMappingURL=a.js.map\n//# debugId=00\n") == Some(("a.js.map", false)),
)
expect("code that writes comments", commentUrl("s+='//# sourceMappingURL=' + url") == None)
expect("template hole", commentUrl("s+=`//# sourceMappingURL=${url}`") == None)
expect("plain word", commentUrl("sourceMappingURL=a.map") == None)
expect("data url", BundleFiles.decodeDataUrl("data:application/json;base64,e30=") == Some("{}"))
expect("data url plain", BundleFiles.decodeDataUrl("data:application/json,%7B%7D") == Some("{}"))
expect(
  "source outside the root is not read",
  BundleFiles.readSource(~root="/nonexistent", ~base="/", "etc/hostname") == None,
)

// Stack lines.
let frameOf = line => StackTrace.parseLine(line)->Option.map(f => (f.url, f.line, f.col))
expect(
  "v8 frame",
  frameOf("    at f (https://x.test/a.js?v=1:3:14)") == Some(("https://x.test/a.js?v=1", 3, 14)),
)
expect("v8 anonymous", frameOf("    at /srv/a.js:3:14") == Some(("/srv/a.js", 3, 14)))
expect("firefox frame", frameOf("f@https://x.test/a.js:3:14") == Some(("https://x.test/a.js", 3, 14)))
expect("message line", frameOf("Error: bad time 10:20:30") == None)
expect(
  "longest tail wins",
  StackTrace.matchBundle("https://x.test/admin/index.js", ["d/app/index.js", "d/admin/index.js"]) ==
    Found("d/admin/index.js"),
)
expect(
  "ties are ambiguous",
  StackTrace.matchBundle("https://x.test/index.js", ["a/index.js", "b/index.js"]) == Ambiguous,
)

// Alignment on a synthetic minified line: every statement keeps two real names.
let statements = 400
let names = Array.fromInitializer(~length=statements, i => `handler${Int.toString(i * 7919)}`)
let original =
  names
  ->Array.mapWithIndex((name, i) => `registry.${name}(${Int.toString(i)});`)
  ->Array.join("\n")
let pieces = names->Array.mapWithIndex((name, i) => `r.${name}(${Int.toString(i)});`)
let generatedText = pieces->Array.join("")
let segments = {
  let col = ref(0)
  pieces->Array.mapWithIndex((piece, i): SourceMapCodec.segment => {
    let at = col.contents
    col := at + String.length(piece)
    {genLine: 0, genCol: at + 2, source: 0, origLine: i, origCol: 9, name: -1}
  })
}
let mapText = (~source=original, segments) => JSON.stringify(
  JSON.Object(
    dict{
      "version": JSON.Number(3.),
      "sources": JSON.Array([JSON.String("src/a.js")]),
      "sourcesContent": JSON.Array([JSON.String(source)]),
      "names": JSON.Array([]),
      "mappings": JSON.String(SourceMapCodec.encodeMappings(segments)),
    },
  ),
)
let inspect = (~isPublic=false, ~map=mapText(segments), text) =>
  MapInspection.inspectMap(
    ~path="a.js",
    ~text,
    ~mapText=map,
    ~mapPath=None,
    ~located=Referenced("a.js.map"),
    ~options={isPublic, requireMaps: false, sourceRoot: "/nonexistent"},
  )
let codes = (i: MapInspection.inspection) => i.findings->Array.map(f => f.code)

expect("faithful", inspect(generatedText).verdict == Faithful)
expect("banner line", {
  let i = inspect("/* banner */\n" ++ generatedText)
  i.verdict == Shifted &&
    switch i.evidence {
    | Some({analysis: {regions: [{status: Drifted({lines: 1, cols: 0})}]}}) => true
    | _ => false
    }
})

let cut = {
  let half = pieces->Array.slice(~start=0, ~end=200)->Array.join("")
  String.length(half)
}
let injected =
  generatedText->String.slice(~start=0, ~end=cut) ++
  "injected();" ++
  generatedText->String.slice(~start=cut)
let shifted = inspect(injected)
expect("edge of an injection is exact", {
  switch shifted.evidence {
  | Some({analysis: {regions: [{status: Aligned, lastAnchor}, {status: Drifted(by), firstAnchor}]}}) =>
    lastAnchor == 199 && firstAnchor == 200 && by == {lines: 0, cols: 11}
  | _ => false
  }
})
expect("repair lands on the true positions", {
  switch MapInspection.repair(shifted) {
  | Error(_) => false
  | Ok(text) =>
    switch SourceMapCodec.decode(text) {
    | Ok((map, [])) =>
      map.segments ==
        segments->Array.mapWithIndex((s, i) => i < 200 ? s : {...s, genCol: s.genCol + 11})
    | _ => false
    }
  }
})
expect(
  "deletion",
  switch inspect(generatedText->String.slice(~start=cut)).evidence {
  | Some({analysis: {regions}}) =>
    regions->Array.some(r => r.status == Drifted({lines: 0, cols: -cut}))
  | None => false
  },
)
let otherSource =
  names->Array.toReversed->Array.mapWithIndex((n, i) => `registry.${n}(${Int.toString(i)});`)->Array.join("\n")
let foreign = inspect(generatedText, ~map=mapText(~source=otherSource, segments))
expect("foreign map", foreign.verdict == Mismatched && codes(foreign)->Array.includes("A002"))
expect("foreign map is not repaired", MapInspection.repair(foreign)->Result.isError)
expect("too small to judge", inspect("r.handler0(0);").verdict != Faithful)
expect("exposure is a note", inspect(generatedText).findings->Array.some(f => f.code == "P001" && f.severity == Note))
expect(
  "exposure fails in public",
  inspect(~isPublic=true, generatedText).findings->Array.some(f =>
    f.code == "P001" && f.severity == Fail
  ),
)
expect("debug id mismatch", {
  let map = mapText(segments)->String.replace(`{"version"`, `{"debugId":"aa","version"`)
  let i = inspect("/* b */\n" ++ generatedText ++ "\n//# debugId=bb\n", ~map)
  codes(i)->Array.includes("M010") && MapInspection.repair(i)->Result.isError
})
expect("prefix added by a renamed import is not a shift", {
  let text = pieces->Array.map(p => p->String.replace("r.", "r.LIB."))->Array.join("")
  let col = ref(0)
  let segments = pieces->Array.mapWithIndex((piece, i): SourceMapCodec.segment => {
    let at = col.contents
    col := at + String.length(piece) + 4
    {genLine: 0, genCol: at + 2, source: 0, origLine: i, origCol: 9, name: -1}
  })
  inspect(text, ~map=mapText(segments)).verdict != Shifted
})
expect("trace corrects a shifted frame", {
  switch StackTrace.prepare(shifted) {
  | None => false
  | Some(prepared) =>
    let at = injected->String.indexOf("handler" ++ Int.toString(300 * 7919))
    let (line, ok) = StackTrace.rewriteLine(
      `    at f (https://x.test/a.js:1:${Int.toString(at + 1)})`,
      ["dist/a.js"],
      _ => Some(prepared),
    )
    ok && line->String.startsWith("    at f (src/a.js:301:10)  [corrected")
  }
})

Console.log(`${Int.toString(passes.contents)} passed, ${Int.toString(failures.contents)} failed`)
process->setExitCode(failures.contents == 0 ? 0 : 1)
