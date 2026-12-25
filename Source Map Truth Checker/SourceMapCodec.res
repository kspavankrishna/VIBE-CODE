// ECMA-426 decoding and encoding. Lines and columns are zero based, columns are UTF-16 code units.

type segment = {
  genLine: int,
  genCol: int,
  // -1 when the segment says "this output came from nowhere".
  source: int,
  origLine: int,
  origCol: int,
  // -1 when the segment has no name.
  name: int,
}

type decodedMap = {
  sources: array<string>,
  sourcesContent: array<option<string>>,
  names: array<string>,
  segments: array<segment>,
  debugId: option<string>,
  isIndexMap: bool,
  // Kept so a repaired map preserves vendor fields it does not understand.
  raw: dict<JSON.t>,
}

type decodeProblem =
  | Unreadable(string)
  | BadVersion(string)
  | BadField(string)
  | BadMappings({line: int, offset: int, reason: string})
  | IndexOutOfRange({kind: string, count: int, firstLine: int, firstCol: int})

exception MappingsError({line: int, offset: int, reason: string})

let base64Alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

let base64Values: array<int> = {
  let table = Array.make(~length=128, -1)
  for i in 0 to 63 {
    table->Array.setUnsafe(String.charCodeAtUnsafe(base64Alphabet, i), i)
  }
  table
}

let minInt32 = -2147483648

let compareGenerated = (a, b) =>
  a.genLine == b.genLine ? Int.compare(a.genCol, b.genCol) : Int.compare(a.genLine, b.genLine)

// Throws MappingsError. Segments come back sorted because the format allows a line to list
// columns out of order, and every consumer needs them in order to search.
let decodeMappings = (mappings: string): array<segment> => {
  let segments = []
  let length = String.length(mappings)
  let cursor = ref(0)
  let line = ref(0)
  let genCol = ref(0)
  let source = ref(0)
  let origLine = ref(0)
  let origCol = ref(0)
  let name = ref(0)
  let ordered = ref(true)
  let previousCol = ref(-1)
  let fields = [0, 0, 0, 0, 0]

  let fail = reason => throw(MappingsError({line: line.contents, offset: cursor.contents, reason}))

  let readVlq = () => {
    let value = ref(0)
    let shift = ref(0)
    let more = ref(true)
    while more.contents {
      let code = cursor.contents < length ? String.charCodeAtUnsafe(mappings, cursor.contents) : 0
      let digit = code < 128 ? base64Values->Array.getUnsafe(code) : -1
      if digit < 0 {
        fail(shift.contents == 0 ? "not a base64 VLQ digit" : "VLQ value is cut short")
      }
      let payload = Int.bitwiseAnd(digit, 31)
      // Seven digits hold 35 bits. Only two bits of the last one fit in 32.
      if shift.contents > 30 || (shift.contents == 30 && payload > 3) {
        fail("VLQ value does not fit in 32 bits")
      }
      value := Int.bitwiseOr(value.contents, Int.shiftLeft(payload, shift.contents))
      shift := shift.contents + 5
      cursor := cursor.contents + 1
      more := Int.bitwiseAnd(digit, 32) != 0
    }
    let magnitude = Int.shiftRightUnsigned(value.contents, 1)
    if Int.bitwiseAnd(value.contents, 1) == 0 {
      magnitude
    } else if magnitude == 0 {
      minInt32
    } else {
      -magnitude
    }
  }

  while cursor.contents < length {
    switch String.charCodeAtUnsafe(mappings, cursor.contents) {
    | 59 =>
      line := line.contents + 1
      genCol := 0
      previousCol := -1
      cursor := cursor.contents + 1
    | 44 => cursor := cursor.contents + 1
    | _ =>
      let count = ref(0)
      let inSegment = ref(true)
      while inSegment.contents {
        if count.contents == 5 {
          fail("segment has more than 5 fields")
        }
        fields->Array.setUnsafe(count.contents, readVlq())
        count := count.contents + 1
        inSegment :=
          cursor.contents < length && {
              let code = String.charCodeAtUnsafe(mappings, cursor.contents)
              code != 44 && code != 59
            }
      }
      if count.contents == 2 || count.contents == 3 {
        fail(`segment has ${Int.toString(count.contents)} fields, only 1, 4 or 5 are legal`)
      }
      genCol := genCol.contents + fields->Array.getUnsafe(0)
      if genCol.contents < 0 {
        fail("generated column went negative")
      }
      if genCol.contents < previousCol.contents {
        ordered := false
      }
      previousCol := genCol.contents
      if count.contents == 1 {
        segments->Array.push({
          genLine: line.contents,
          genCol: genCol.contents,
          source: -1,
          origLine: 0,
          origCol: 0,
          name: -1,
        })
      } else {
        source := source.contents + fields->Array.getUnsafe(1)
        origLine := origLine.contents + fields->Array.getUnsafe(2)
        origCol := origCol.contents + fields->Array.getUnsafe(3)
        if source.contents < 0 || origLine.contents < 0 || origCol.contents < 0 {
          fail("source index, original line or original column went negative")
        }
        let hasName = count.contents == 5
        if hasName {
          name := name.contents + fields->Array.getUnsafe(4)
          if name.contents < 0 {
            fail("name index went negative")
          }
        }
        segments->Array.push({
          genLine: line.contents,
          genCol: genCol.contents,
          source: source.contents,
          origLine: origLine.contents,
          origCol: origCol.contents,
          name: hasName ? name.contents : -1,
        })
      }
    }
  }
  if !ordered.contents {
    segments->Array.sort(compareGenerated)
  }
  segments
}

let encodeVlq = (value: int): string => {
  let out = ref("")
  let rest = ref(
    if value == minInt32 {
      1
    } else if value < 0 {
      Int.bitwiseOr(Int.shiftLeft(-value, 1), 1)
    } else {
      Int.shiftLeft(value, 1)
    },
  )
  let more = ref(true)
  while more.contents {
    let digit = Int.bitwiseAnd(rest.contents, 31)
    rest := Int.shiftRightUnsigned(rest.contents, 5)
    more := rest.contents != 0
    let coded = more.contents ? Int.bitwiseOr(digit, 32) : digit
    out := out.contents ++ String.charAt(base64Alphabet, coded)
  }
  out.contents
}

// Expects segments in generated order.
let encodeMappings = (segments: array<segment>): string => {
  let parts = []
  let line = ref(0)
  let genCol = ref(0)
  let source = ref(0)
  let origLine = ref(0)
  let origCol = ref(0)
  let name = ref(0)
  let first = ref(true)
  segments->Array.forEach(s => {
    if s.genLine > line.contents {
      parts->Array.push(String.repeat(";", s.genLine - line.contents))
      line := s.genLine
      genCol := 0
      first := true
    }
    if !first.contents {
      parts->Array.push(",")
    }
    first := false
    parts->Array.push(encodeVlq(s.genCol - genCol.contents))
    genCol := s.genCol
    if s.source >= 0 {
      parts->Array.push(encodeVlq(s.source - source.contents))
      parts->Array.push(encodeVlq(s.origLine - origLine.contents))
      parts->Array.push(encodeVlq(s.origCol - origCol.contents))
      source := s.source
      origLine := s.origLine
      origCol := s.origCol
      if s.name >= 0 {
        parts->Array.push(encodeVlq(s.name - name.contents))
        name := s.name
      }
    }
  })
  parts->Array.join("")
}

let field = (object, key): option<JSON.t> => object->Dict.get(key)

let stringField = (object, key) =>
  switch object->field(key) {
  | Some(String(value)) => Some(value)
  | _ => None
  }

let arrayField = (object, key) =>
  switch object->field(key) {
  | Some(Array(items)) => items
  | _ => []
  }

let joinSourceRoot = (root, source) =>
  if root == "" || /^([a-zA-Z][a-zA-Z0-9+.-]*:|\/)/->RegExp.test(source) {
    source
  } else if root->String.endsWith("/") {
    root ++ source
  } else {
    root ++ "/" ++ source
  }

type rec partial = {
  pSources: array<string>,
  pContent: array<option<string>>,
  pNames: array<string>,
  pSegments: array<segment>,
}

let decodePlain = (object): partial => {
  let root = object->stringField("sourceRoot")->Option.getOr("")
  let pSources = object->arrayField("sources")->Array.map(item =>
    switch item {
    | String(source) => joinSourceRoot(root, source)
    | _ => ""
    }
  )
  let content = object->arrayField("sourcesContent")
  {
    pSources,
    pContent: pSources->Array.mapWithIndex((_, i) =>
      switch content[i] {
      | Some(String(text)) => Some(text)
      | _ => None
      }
    ),
    pNames: object
    ->arrayField("names")
    ->Array.map(item =>
      switch item {
      | String(name) => name
      | _ => ""
      }
    ),
    pSegments: decodeMappings(object->stringField("mappings")->Option.getOr("")),
  }
}

let intField = (object, key) =>
  switch object->field(key) {
  | Some(Number(value)) if value >= 0. && value <= 2147483647. => Some(Float.toInt(value))
  | _ => None
  }

// Flattens an index map. Each section is authoritative until the next one starts.
let decodeSections = (sections: array<JSON.t>): result<partial, string> => {
  let out = {pSources: [], pContent: [], pNames: [], pSegments: []}
  let parsed = sections->Array.map(section =>
    switch section {
    | Object(object) =>
      switch (object->field("offset"), object->field("map")) {
      | (Some(Object(offset)), Some(Object(map))) =>
        switch (offset->intField("line"), offset->intField("column")) {
        | (Some(line), Some(column)) =>
          map->field("sections") == None
            ? Ok((line, column, map))
            : Error("index maps cannot be nested")
        | _ => Error("section offset needs a line and a column")
        }
      | _ => Error("section needs an offset and an embedded map")
      }
    | _ => Error("section is not an object")
    }
  )
  let failure = ref(None)
  let previous = ref((0, 0))
  parsed->Array.forEachWithIndex((section, i) =>
    switch (failure.contents, section) {
    | (Some(_), _) => ()
    | (None, Error(reason)) => failure := Some(reason)
    | (None, Ok((line, column, map))) =>
      let (previousLine, previousColumn) = previous.contents
      if line < previousLine || (line == previousLine && column < previousColumn) {
        failure := Some("sections are not in order")
      } else {
        previous := (line, column)
        let limit = switch parsed[i + 1] {
        | Some(Ok((nextLine, nextColumn, _))) => Some((nextLine, nextColumn))
        | _ => None
        }
        let part = decodePlain(map)
        let sourceBase = Array.length(out.pSources)
        let nameBase = Array.length(out.pNames)
        part.pSources->Array.forEach(s => out.pSources->Array.push(s))
        part.pContent->Array.forEach(c => out.pContent->Array.push(c))
        part.pNames->Array.forEach(n => out.pNames->Array.push(n))
        part.pSegments->Array.forEach(s => {
          let genLine = s.genLine + line
          let genCol = s.genLine == 0 ? s.genCol + column : s.genCol
          let inside = switch limit {
          | Some((nextLine, nextColumn)) =>
            genLine < nextLine || (genLine == nextLine && genCol < nextColumn)
          | None => true
          }
          if inside {
            out.pSegments->Array.push({
              ...s,
              genLine,
              genCol,
              source: s.source < 0 ? -1 : s.source + sourceBase,
              name: s.name < 0 ? -1 : s.name + nameBase,
            })
          }
        })
      }
    }
  )
  switch failure.contents {
  | Some(reason) => Error(reason)
  | None => Ok(out)
  }
}

// Servers may prefix JSON with )]}' to stop cross site inclusion. ECMA-426 says skip that line.
let stripXssiPrefix = text =>
  if text->String.startsWith(")]}") {
    switch text->String.indexOf("\n") {
    | -1 => ""
    | at => text->String.slice(~start=at + 1)
    }
  } else {
    text
  }

let outOfRange = (segments, kind, limit, pick) => {
  let count = ref(0)
  let first = ref(None)
  segments->Array.forEach(s =>
    if pick(s) >= limit {
      count := count.contents + 1
      if first.contents == None {
        first := Some(s)
      }
    }
  )
  switch first.contents {
  | Some(s) =>
    Some(
      IndexOutOfRange({kind, count: count.contents, firstLine: s.genLine, firstCol: s.genCol}),
    )
  | None => None
  }
}

// A map with out of range indexes is still returned, with those segments dropped, because the
// rest of it can be checked.
let decode = (text: string): result<(decodedMap, array<decodeProblem>), decodeProblem> =>
  switch JSON.parseOrThrow(stripXssiPrefix(text)) {
  | exception JsExn(error) =>
    Error(Unreadable(error->JsExn.message->Option.getOr("not valid JSON")))
  | Object(raw) =>
    switch raw->field("version") {
    | Some(Number(3.)) =>
      let sections = switch raw->field("sections") {
      | Some(Array(items)) => Some(items)
      | _ => None
      }
      switch switch sections {
      | Some(items) => decodeSections(items)
      | None =>
        switch (raw->field("mappings"), raw->field("sources")) {
        | (Some(String(_)), Some(Array(_))) => Ok(decodePlain(raw))
        | (Some(String(_)), _) => Error("sources is missing or not a list")
        | _ => Error("mappings is missing or not a string")
        }
      } {
      | exception MappingsError({line, offset, reason}) =>
        Error(BadMappings({line, offset, reason}))
      | Error(reason) => Error(BadField(reason))
      | Ok({pSources, pContent, pNames, pSegments}) =>
        let sourceCount = Array.length(pSources)
        let nameCount = Array.length(pNames)
        let problems =
          [
            outOfRange(pSegments, "source", sourceCount, s => s.source),
            outOfRange(pSegments, "name", nameCount, s => s.name),
          ]->Array.keepSome
        let segments =
          problems == []
            ? pSegments
            : pSegments->Array.filter(s => s.source < sourceCount && s.name < nameCount)
        let debugId = switch raw->stringField("debugId") {
        | Some(id) => Some(id)
        | None => raw->stringField("debug_id")
        }
        Ok((
          {
            sources: pSources,
            sourcesContent: pContent,
            names: pNames,
            segments,
            debugId,
            isIndexMap: sections != None,
            raw,
          },
          problems,
        ))
      }
    | Some(other) => Error(BadVersion(JSON.stringify(other)))
    | None => Error(BadVersion("missing"))
    }
  | _ => Error(Unreadable("top level value is not an object"))
  }

// Writes a map with new segments. Position dependent extensions are dropped because they would
// still describe the old layout.
let encodeMap = (map: decodedMap, segments: array<segment>): string => {
  let out = if map.isIndexMap {
    let fresh = Dict.make()
    ["file", "debugId", "debug_id"]->Array.forEach(key =>
      switch map.raw->field(key) {
      | Some(value) => fresh->Dict.set(key, value)
      | None => ()
      }
    )
    fresh->Dict.set("version", JSON.Number(3.))
    fresh->Dict.set("sources", JSON.Array(map.sources->Array.map(s => JSON.String(s))))
    fresh->Dict.set("names", JSON.Array(map.names->Array.map(n => JSON.String(n))))
    fresh->Dict.set(
      "sourcesContent",
      JSON.Array(
        map.sourcesContent->Array.map(content =>
          switch content {
          | Some(text) => JSON.String(text)
          | None => JSON.Null
          }
        ),
      ),
    )
    fresh
  } else {
    map.raw->Dict.copy
  }
  ["scopes", "rangeMappings", "x_com_bloomberg_sourcesFunctionMappings"]->Array.forEach(key =>
    out->Dict.delete(key)
  )
  out->Dict.set("mappings", JSON.String(encodeMappings(segments)))
  JSON.stringify(JSON.Object(out))
}

// The last segment at or before the position on the same line, or -1.
let findSegment = (segments: array<segment>, line: int, col: int): int => {
  let low = ref(0)
  let high = ref(Array.length(segments))
  while low.contents < high.contents {
    let mid = (low.contents + high.contents) / 2
    let s = segments->Array.getUnsafe(mid)
    if s.genLine < line || (s.genLine == line && s.genCol <= col) {
      low := mid + 1
    } else {
      high := mid
    }
  }
  let at = low.contents - 1
  at >= 0 && (segments->Array.getUnsafe(at)).genLine == line ? at : -1
}
