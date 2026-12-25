// Decides whether a source map still describes the file it ships with.
//
// A word that survived the build is an anchor: the map says it came from an original position and
// the same word should be sitting at the generated position. When it is not, the places where the
// word really is vote for how far the file has moved under the map.

type offset = {lines: int, cols: int}

let zero = {lines: 0, cols: 0}

type status =
  | Aligned
  | Drifted(offset)
  | Contradicted
  | Thin

type anchor = {
  segment: int,
  line: int,
  col: int,
  // 1 when the original token opens with a quote and the word sits one column further in.
  quoted: int,
  word: string,
  // The map only knows lines, so the word may sit at any column of its line.
  wholeLine: bool,
  source: int,
  spots: array<int>,
}

type region = {
  status: status,
  // Inclusive anchor range.
  firstAnchor: int,
  lastAnchor: int,
  // Segments from here on belong to this region.
  firstSegment: int,
  anchors: int,
  matched: int,
}

type analysis = {
  anchors: array<anchor>,
  regions: array<region>,
}

let windowSize = 48

// A word seen more often than this says little about where it moved to.
let maxVotingSpots = 48

// At or above this share a window is trusted without looking for a better offset.
let healthyShare = 0.5

// Fewer matches than this can be luck, whatever the share.
let minimumMatches = 6

let minimumDriftShare = 0.3

// An aligned window can score low when a minifier renames most of it. Random hits do not reach
// this share.
let survivingShare = 0.12

// A contradicting run no longer than this, with the same offset on both sides, is rewritten code.
let maxBridgedAnchors = 4 * windowSize

// Below this many anchors a region cannot prove that the map is wrong.
let minimumContradictingAnchors = 40

// Cheap source maps carry one segment per line and always point at column zero.
let isLineOnly = (map: SourceMapCodec.decodedMap): bool => {
  let sourced = ref(0)
  let flat = ref(0)
  map.segments->Array.forEach(s =>
    if s.source >= 0 {
      sourced := sourced.contents + 1
      if s.genCol == 0 && s.origCol == 0 {
        flat := flat.contents + 1
      }
    }
  )
  sourced.contents > 0 && Int.toFloat(flat.contents) >= 0.98 *. Int.toFloat(sourced.contents)
}

// The rarest word of an original line that also exists in the output.
let rarestWord = (original: SourceText.t, line: int, index: SourceText.wordIndex) => {
  let best = ref(None)
  let at = ref(original.lineStarts->Array.getUnsafe(line))
  // Enough for any line a person wrote. Longer ones are generated and carry no better evidence.
  let end = Math.Int.min(original.lineEnds->Array.getUnsafe(line), at.contents + 400)
  while at.contents < end {
    let word = original.text->SourceText.wordAt(at.contents)
    if String.length(word) >= 2 {
      let spots = index->SourceText.occurrences(word)
      let count = Array.length(spots)
      switch best.contents {
      | Some((_, known)) if Array.length(known) <= count => ()
      | _ if count == 0 => ()
      | _ => best := Some((word, spots))
      }
    }
    at := at.contents + Math.Int.max(1, String.length(word))
  }
  best.contents
}

let isBlankLine = (t: SourceText.t, line: int): bool =>
  line < SourceText.lineCount(t) &&
    t.text
    ->String.slice(
      ~start=t.lineStarts->Array.getUnsafe(line),
      ~end=t.lineEnds->Array.getUnsafe(line),
    )
    ->String.trim == ""

let collectAnchors = (
  map: SourceMapCodec.decodedMap,
  generated: SourceText.t,
  originals: array<option<SourceText.t>>,
  index: SourceText.wordIndex,
): array<anchor> => {
  let anchors = []
  let lineOnly = isLineOnly(map)
  let previous = ref((-1, -1, -1))
  map.segments->Array.forEachWithIndex((s, i) => {
    let here = (s.source, s.origLine, s.origCol)
    // Several segments in a row often point at one original token. Count it once.
    if s.source >= 0 && here != previous.contents {
      switch originals->Array.getUnsafe(s.source) {
      | None => ()
      | Some(original) =>
        let at = original->SourceText.offsetOf(s.origLine, s.origCol)
        if at >= 0 && lineOnly && isBlankLine(generated, s.genLine) {
          // Bundlers blank out imports and re-exports they moved elsewhere. Nothing to compare.
          ()
        } else if at >= 0 && lineOnly {
          switch rarestWord(original, s.origLine, index) {
          | Some((word, spots)) =>
            anchors->Array.push({
              segment: i,
              line: s.genLine,
              col: 0,
              quoted: 0,
              word,
              wholeLine: true,
              source: s.source,
              spots,
            })
          | None => ()
          }
        } else if at >= 0 {
          let quoted = SourceText.isQuoteCode(SourceText.codeAt(original.text, at)) ? 1 : 0
          let word = SourceText.wordAt(original.text, at + quoted)
          if String.length(word) >= 2 {
            let spots = index->SourceText.occurrences(word)
            // A word that is nowhere in the output was renamed or removed. It proves nothing.
            if Array.length(spots) > 0 {
              anchors->Array.push({
                segment: i,
                line: s.genLine,
                col: s.genCol,
                quoted,
                word,
                wholeLine: false,
                source: s.source,
                spots,
              })
            }
          }
        }
      }
    }
    previous := here
  })
  anchors
}

let isOnLine = (generated: SourceText.t, line: int, spots: array<int>): bool =>
  line >= 0 &&
  line < SourceText.lineCount(generated) && {
    let start = generated.lineStarts->Array.getUnsafe(line)
    let end = generated.lineEnds->Array.getUnsafe(line)
    // Spots ascend, so the first one past the line start decides.
    let low = ref(0)
    let high = ref(Array.length(spots))
    while low.contents < high.contents {
      let mid = (low.contents + high.contents) / 2
      if spots->Array.getUnsafe(mid) < start {
        low := mid + 1
      } else {
        high := mid
      }
    }
    low.contents < Array.length(spots) && spots->Array.getUnsafe(low.contents) < end
  }

let matches = (generated: SourceText.t, a: anchor, by: offset): bool => {
  let at = a.wholeLine ? -1 : generated->SourceText.offsetOf(a.line + by.lines, a.col + by.cols)
  a.wholeLine
    ? by.cols == 0 && isOnLine(generated, a.line + by.lines, a.spots)
    : at >= 0 &&
    (SourceText.isWordHere(generated.text, at + a.quoted, a.word) ||
    // Quotes come and go in a build: JSX tags gain them, property keys lose them.
    (
      a.quoted == 1
        ? SourceText.isWordHere(generated.text, at, a.word)
        : SourceText.isQuoteCode(SourceText.codeAt(generated.text, at)) &&
          SourceText.isWordHere(generated.text, at + 1, a.word)
    ))
}

let countMatches = (generated, anchors, first, last, by) => {
  let count = ref(0)
  for i in first to last {
    if matches(generated, anchors->Array.getUnsafe(i), by) {
      count := count.contents + 1
    }
  }
  count.contents
}

// Longer lines hold so many words that finding one of them there is no evidence.
let maxReadableLine = 300

// The word is at least on the line the map names, which is all a transpiled line can promise.
let isOnReadableLine = (generated: SourceText.t, a: anchor, by: offset): bool => {
  let line = a.line + by.lines
  line >= 0 &&
  line < SourceText.lineCount(generated) &&
  generated.lineEnds->Array.getUnsafe(line) - generated.lineStarts->Array.getUnsafe(line) <=
    maxReadableLine &&
  isOnLine(generated, line, a.spots)
}

let countOnLines = (generated, anchors, first, last, by) => {
  let count = ref(0)
  for i in first to last {
    let a = anchors->Array.getUnsafe(i)
    if matches(generated, a, by) || isOnReadableLine(generated, a, by) {
      count := count.contents + 1
    }
  }
  count.contents
}

// Inserted text moves columns on one line only, and there it moves every word. Two patterns look
// similar and are not shifts. A transpiler that rewrites statements gives one offset per line on
// many lines. A renamed import such as React.useState puts the same prefix before every word.
let columnsReallyMoved = (generated: SourceText.t, anchors, first, last, by: offset, moved: int) =>
  by.cols == 0 || {
      let repeats = ref(0)
      let previous = ref(-1)
      let gaps = Map.make()
      let commonGap = ref(0)
      for i in first to last {
        let a = anchors->Array.getUnsafe(i)
        if matches(generated, a, by) {
          if a.line == previous.contents {
            repeats := repeats.contents + 1
          }
          previous := a.line
          if by.lines == 0 {
            let at = generated->SourceText.offsetOf(a.line, a.col + Math.Int.min(0, by.cols))
            let gap =
              generated.text->String.slice(~start=at, ~end=at + Math.Int.min(40, Math.Int.abs(by.cols)))
            let seen = gaps->Map.get(gap)->Option.getOr(0) + 1
            gaps->Map.set(gap, seen)
            commonGap := Math.Int.max(commonGap.contents, seen)
          }
        }
      }
      repeats.contents >= minimumMatches - 1 &&
      3 * repeats.contents >= moved &&
      2 * commonGap.contents <= moved
    }

type ballot = {by: offset, mutable weight: float}

// A Hough transform over offsets. Each anchor votes for every offset that would put its word on
// top of a real occurrence. Rare words carry more weight. True drift is the one offset they share.
let electOffset = (
  generated: SourceText.t,
  index: SourceText.wordIndex,
  anchors: array<anchor>,
  first: int,
  last: int,
  ~linesOnly: bool,
): option<offset> => {
  let ballots: Map.t<float, ballot> = Map.make()
  let best = ref(None)
  for i in first to last {
    let a = anchors->Array.getUnsafe(i)
    let count = Array.length(a.spots)
    if count <= maxVotingSpots {
      let weight = Math.log2(1. +. Int.toFloat(index.total) /. Int.toFloat(count))
      a.spots->Array.forEach(spot => {
        let (line, col) = generated->SourceText.positionOf(spot)
        let by = {lines: line - a.line, cols: linesOnly || a.wholeLine ? 0 : col - a.col - a.quoted}
        if by.lines != 0 || by.cols != 0 {
          // Columns stay far below 2^30, so the pair fits a double without collisions.
          let key = Int.toFloat(by.lines) *. 2147483648. +. Int.toFloat(by.cols)
          let ballot = switch ballots->Map.get(key) {
          | Some(ballot) => ballot
          | None =>
            let ballot = {by, weight: 0.}
            ballots->Map.set(key, ballot)
            ballot
          }
          ballot.weight = ballot.weight +. weight
          switch best.contents {
          | Some(leader) if leader.weight >= ballot.weight => ()
          | _ => best := Some(ballot)
          }
        }
      })
    }
  }
  best.contents->Option.map(ballot => ballot.by)
}

let judgeWindow = (generated, index, anchors, first, last, hint: offset): status => {
  let size = last - first + 1
  let share = count => Int.toFloat(count) /. Int.toFloat(size)
  let still = countMatches(generated, anchors, first, last, zero)
  if still >= minimumMatches && share(still) >= healthyShare {
    Aligned
  } else {
    let score = by => (by, countMatches(generated, anchors, first, last, by))
    let (hinted, hintedCount) = hint == zero ? (zero, 0) : score(hint)
    let (by, moved) = if share(hintedCount) >= healthyShare {
      (hinted, hintedCount)
    } else {
      switch electOffset(generated, index, anchors, first, last, ~linesOnly=false) {
      | Some(elected) =>
        let (elected, electedCount) = score(elected)
        electedCount > hintedCount ? (elected, electedCount) : (hinted, hintedCount)
      | None => (hinted, hintedCount)
      }
    }
    // An offset the previous window already established needs no more proof than staying put does.
    let needed = by == hint ? survivingShare : minimumDriftShare
    let proven = moved >= minimumMatches && moved >= 2 * still && share(moved) >= needed
    let onLines = Lazy.make(() => countOnLines(generated, anchors, first, last, zero))
    if (
      proven &&
      columnsReallyMoved(generated, anchors, first, last, by, moved) &&
      // Repetitive code matches itself a few lines away. Moving has to be twice as good
      // as staying put.
      (by.lines == 0 ||
        countOnLines(generated, anchors, first, last, by) >= 2 * Lazy.get(onLines))
    ) {
      Drifted(by)
    } else if still >= minimumMatches && share(still) >= survivingShare {
      Aligned
    } else {
      let onLines = Lazy.get(onLines)
      // Columns can disagree when a bundler re-indents. The lines may still move together.
      let lineOffset = switch electOffset(
        generated,
        index,
        anchors,
        first,
        last,
        ~linesOnly=true,
      ) {
      | Some(elected) => elected
      | None => zero
      }
      let onOtherLines = countOnLines(generated, anchors, first, last, lineOffset)
      if onOtherLines >= 2 * onLines && onOtherLines >= minimumMatches && share(onOtherLines) >= healthyShare {
        Drifted(lineOffset)
      } else if onLines >= minimumMatches && share(onLines) >= healthyShare {
        Aligned
      } else if size < windowSize / 2 {
        Thin
      } else {
        Contradicted
      }
    }
  }
}

let offsetOfStatus = status =>
  switch status {
  | Aligned => Some(zero)
  | Drifted(by) => Some(by)
  | Contradicted | Thin => None
  }

type span = {mutable verdict: status, first: int, mutable last: int}

// Windows are coarse. Slide the edge between two regions to where the left offset stops
// explaining the anchors and the right one starts.
let refineEdge = (generated, anchors, left: span, right: span) =>
  switch (offsetOfStatus(left.verdict), offsetOfStatus(right.verdict)) {
  | (Some(a), Some(b)) =>
    let from = Math.Int.max(left.first, left.last - windowSize + 1)
    let to = Math.Int.min(right.last, right.first + windowSize - 1)
    let score = ref(countMatches(generated, anchors, from, to, b))
    let bestScore = ref(score.contents)
    let edge = ref(from)
    for i in from to to {
      let anchor = anchors->Array.getUnsafe(i)
      let delta =
        (matches(generated, anchor, a) ? 1 : 0) - (matches(generated, anchor, b) ? 1 : 0)
      score := score.contents + delta
      if score.contents > bestScore.contents {
        bestScore := score.contents
        edge := i + 1
      }
    }
    edge.contents
  | _ => right.first
  }

let previousTrusted = (spans: array<span>, trusted, from) => {
  let at = ref(from - 1)
  while at.contents >= 0 && !trusted(spans->Array.getUnsafe(at.contents)) {
    at := at.contents - 1
  }
  spans[at.contents]
}

let nextTrusted = (spans: array<span>, trusted, from) => {
  let at = ref(from + 1)
  while at.contents < Array.length(spans) && !trusted(spans->Array.getUnsafe(at.contents)) {
    at := at.contents + 1
  }
  spans[at.contents]
}

let analyse = (
  map: SourceMapCodec.decodedMap,
  generated: SourceText.t,
  originals: array<option<SourceText.t>>,
): analysis => {
  let index = SourceText.indexWords(generated.text)
  let anchors = collectAnchors(map, generated, originals, index)
  let total = Array.length(anchors)
  let spans: array<span> = []
  let hint = ref(zero)
  let start = ref(0)
  while start.contents < total {
    // The tail joins the last full window so it is never judged on a handful of anchors.
    let remaining = total - start.contents
    let size = remaining < windowSize + windowSize / 2 ? remaining : windowSize
    let last = start.contents + size - 1
    let verdict = judgeWindow(generated, index, anchors, start.contents, last, hint.contents)
    switch verdict {
    | Drifted(by) => hint := by
    | _ => ()
    }
    switch spans->Array.last {
    | Some(previous) if previous.verdict == verdict =>
      previous.last = last
    | _ => spans->Array.push({verdict, first: start.contents, last})
    }
    start := last + 1
  }

  // Inserting or deleting text never reorders it. A drift that would carry its span past the span
  // before or after it is a coincidence between look alike passages.
  let edgeOf = (s: span, index) => {
    let a = anchors->Array.getUnsafe(index)
    let by = offsetOfStatus(s.verdict)->Option.getOr(zero)
    (a.line + by.lines, a.col + by.cols)
  }
  let inOrder = ((lineA, colA), (lineB, colB)) => lineA < lineB || (lineA == lineB && colA <= colB)
  let trusted = (s: span) => offsetOfStatus(s.verdict) != None
  let sizeOf = (s: span) => s.last - s.first + 1
  let disordered = spans->Array.mapWithIndex((s, i) =>
    switch s.verdict {
    | Drifted(_) =>
      // Span ends are still coarse here, so compare the far edge of each pair, which is safe from
      // a window that straddles the boundary. When two spans cannot both be right, the one with less evidence loses.
      let conflictsBefore = switch spans->previousTrusted(trusted, i) {
      | Some(p) => sizeOf(p) >= sizeOf(s) && !inOrder(edgeOf(p, p.last), edgeOf(s, s.last))
      | None => false
      }
      let conflictsAfter = switch spans->nextTrusted(trusted, i) {
      | Some(n) => sizeOf(n) >= sizeOf(s) && !inOrder(edgeOf(s, s.first), edgeOf(n, n.first))
      | None => false
      }
      conflictsBefore || conflictsAfter
    | _ => false
    }
  )
  spans->Array.forEachWithIndex((s, i) =>
    if disordered->Array.getUnsafe(i) {
      s.verdict = Contradicted
    }
  )

  let merge = (list: array<span>) => {
    let out: array<span> = []
    list->Array.forEach(s =>
      switch out->Array.last {
      | Some(previous) if previous.verdict == s.verdict => previous.last = s.last
      | _ => out->Array.push(s)
      }
    )
    out
  }
  // A short run that agrees with nothing, between two runs that agree with each other, is a
  // heavily rewritten passage. It is not proof of a wrong map.
  let settled = {
    let list = merge(spans)
    list->Array.forEachWithIndex((s, i) => {
      let size = s.last - s.first + 1
      if s.verdict == Contradicted && size < minimumContradictingAnchors {
        s.verdict = Thin
      }
      if !trusted(s) {
        switch (i > 0 ? list[i - 1] : None, list[i + 1]) {
        | (Some(before), Some(after))
          if trusted(before) && before.verdict == after.verdict && size <= maxBridgedAnchors =>
          s.verdict = before.verdict
        | (Some(neighbour), None) | (None, Some(neighbour))
          if trusted(neighbour) && size < 2 * windowSize =>
          s.verdict = neighbour.verdict
        | _ => ()
        }
      }
    })
    merge(list)
  }

  // Edges can swallow a short region whole. Dropping it may leave equal neighbours to join.
  let edges = settled->Array.mapWithIndex((s, i) =>
    switch settled[i - 1] {
    | Some(previous) if i > 0 => refineEdge(generated, anchors, previous, s)
    | _ => 0
    }
  )
  let final: array<span> = []
  settled->Array.forEachWithIndex((s, i) => {
    let first = edges->Array.getUnsafe(i)
    let last = switch edges[i + 1] {
    | Some(next) => next - 1
    | None => total - 1
    }
    if last >= first {
      switch final->Array.last {
      | Some(previous) if previous.verdict == s.verdict => previous.last = last
      | _ => final->Array.push({verdict: s.verdict, first, last})
      }
    }
  })
  let regions = final->Array.mapWithIndex((s, i) => {
    status: s.verdict,
    firstAnchor: s.first,
    lastAnchor: s.last,
    firstSegment: i == 0 ? 0 : (anchors->Array.getUnsafe(s.first)).segment,
    anchors: s.last - s.first + 1,
    matched: countOnLines(
      generated,
      anchors,
      s.first,
      s.last,
      offsetOfStatus(s.verdict)->Option.getOr(zero),
    ),
  })
  {anchors, regions}
}

type placed = {segment: SourceMapCodec.segment, region: int}

// Moves every segment by the offset of its region. Segments that land outside the file described
// text that is gone, so they are dropped.
let correct = (
  map: SourceMapCodec.decodedMap,
  generated: SourceText.t,
  analysis: analysis,
): array<placed> => {
  let placed = []
  let region = ref(0)
  let regionCount = Array.length(analysis.regions)
  map.segments->Array.forEachWithIndex((s, i) => {
    while (
      region.contents + 1 < regionCount &&
        (analysis.regions->Array.getUnsafe(region.contents + 1)).firstSegment <= i
    ) {
      region := region.contents + 1
    }
    let by = switch analysis.regions[region.contents] {
    | Some({status: Drifted(by)}) => by
    | _ => zero
    }
    let moved = {...s, genLine: s.genLine + by.lines, genCol: s.genCol + by.cols}
    if (
      by == zero || generated->SourceText.offsetOf(moved.genLine, moved.genCol) >= 0
    ) {
      placed->Array.push({segment: moved, region: region.contents})
    }
  })
  placed->Array.sort((a, b) => SourceMapCodec.compareGenerated(a.segment, b.segment))
  placed
}
