// A text plus the line table and word index that map checking needs.

type t = {
  text: string,
  lineStarts: array<int>,
  // End of each line without its terminator.
  lineEnds: array<int>,
}

// JavaScript also breaks lines on U+2028 and U+2029, CSS on form feed. Counting them wrong would
// look exactly like a drifted map, so the caller says which language this is.
type language = Script | Stylesheet

let languageOf = path => /\.(css|scss|sass|less|pcss)$/i->RegExp.test(path) ? Stylesheet : Script

let make = (text: string, language: language): t => {
  let lineStarts = [0]
  let lineEnds = []
  let length = String.length(text)
  let i = ref(0)
  while i.contents < length {
    let code = String.charCodeAtUnsafe(text, i.contents)
    let width = if code == 10 {
      1
    } else if code == 13 {
      i.contents + 1 < length && String.charCodeAtUnsafe(text, i.contents + 1) == 10 ? 2 : 1
    } else if code == 0x2028 || code == 0x2029 {
      language == Script ? 1 : 0
    } else if code == 12 {
      language == Stylesheet ? 1 : 0
    } else {
      0
    }
    if width > 0 {
      lineEnds->Array.push(i.contents)
      lineStarts->Array.push(i.contents + width)
      i := i.contents + width
    } else {
      i := i.contents + 1
    }
  }
  lineEnds->Array.push(length)
  {text, lineStarts, lineEnds}
}

let lineCount = t => Array.length(t.lineStarts)

// -1 when the position is not inside the text. One past the last column is a legal position.
let offsetOf = (t: t, line: int, col: int): int =>
  if line < 0 || col < 0 || line >= Array.length(t.lineStarts) {
    -1
  } else {
    let offset = t.lineStarts->Array.getUnsafe(line) + col
    offset <= t.lineEnds->Array.getUnsafe(line) ? offset : -1
  }

let positionOf = (t: t, offset: int): (int, int) => {
  let low = ref(0)
  let high = ref(Array.length(t.lineStarts))
  while high.contents - low.contents > 1 {
    let mid = (low.contents + high.contents) / 2
    if t.lineStarts->Array.getUnsafe(mid) <= offset {
      low := mid
    } else {
      high := mid
    }
  }
  (low.contents, offset - t.lineStarts->Array.getUnsafe(low.contents))
}

// Everything above ASCII counts as a word character. That is a little too generous but it keeps
// identifiers written in any script whole without loading Unicode tables.
let isWordCode = code =>
  (code >= 97 && code <= 122) ||
  (code >= 65 && code <= 90) ||
  (code >= 48 && code <= 57) ||
  code == 95 ||
  code == 36 ||
  (code >= 128 && code != 0x2028 && code != 0x2029)

let isDigitCode = code => code >= 48 && code <= 57

let isQuoteCode = code => code == 34 || code == 39 || code == 96

let codeAt = (text, offset) =>
  offset >= 0 && offset < String.length(text) ? String.charCodeAtUnsafe(text, offset) : 0

let maxWordLength = 80

// The whole word that starts exactly at offset. Empty when offset is inside a word, on
// punctuation or on a number.
let wordAt = (text: string, offset: int): string => {
  let first = codeAt(text, offset)
  if !isWordCode(first) || isDigitCode(first) || isWordCode(codeAt(text, offset - 1)) {
    ""
  } else {
    let end = ref(offset + 1)
    while end.contents - offset <= maxWordLength && isWordCode(codeAt(text, end.contents)) {
      end := end.contents + 1
    }
    end.contents - offset > maxWordLength ? "" : text->String.slice(~start=offset, ~end=end.contents)
  }
}

let isWordHere = (text: string, offset: int, word: string): bool =>
  offset >= 0 &&
  text->String.startsWithFrom(word, offset) &&
  !isWordCode(codeAt(text, offset + String.length(word))) &&
  !isWordCode(codeAt(text, offset - 1))

type wordIndex = {
  offsets: Map.t<string, array<int>>,
  total: int,
}

let indexWords = (text: string): wordIndex => {
  let offsets = Map.make()
  let total = ref(0)
  let length = String.length(text)
  let i = ref(0)
  while i.contents < length {
    let code = String.charCodeAtUnsafe(text, i.contents)
    if isWordCode(code) {
      let start = i.contents
      i := start + 1
      while i.contents < length && isWordCode(String.charCodeAtUnsafe(text, i.contents)) {
        i := i.contents + 1
      }
      let size = i.contents - start
      if !isDigitCode(code) && size >= 2 && size <= maxWordLength {
        total := total.contents + 1
        let word = text->String.slice(~start, ~end=i.contents)
        switch offsets->Map.get(word) {
        | Some(list) => list->Array.push(start)
        | None => offsets->Map.set(word, [start])
        }
      }
    } else {
      i := i.contents + 1
    }
  }
  {offsets, total: total.contents}
}

let occurrences = (index: wordIndex, word: string): array<int> =>
  index.offsets->Map.get(word)->Option.getOr([])

// How many words sit between two offsets, stopping at a limit.
let countWords = (text: string, start: int, end: int): int => {
  let count = ref(0)
  let inside = ref(false)
  for i in start to end - 1 {
    let word = isWordCode(String.charCodeAtUnsafe(text, i))
    if word && !inside.contents {
      count := count.contents + 1
    }
    inside := word
  }
  count.contents
}

// One line, control characters replaced, safe to print in a terminal or a CI log.
let excerpt = (text: string, start: int, limit: int): string => {
  let from = Math.Int.max(0, start)
  let raw = text->String.slice(~start=from, ~end=from + limit)
  let clean = raw->String.replaceRegExp(/[\u0000-\u001f\u007f-\u009f\u2028\u2029]+/g, " ")
  from + limit < String.length(text) ? clean ++ "..." : clean
}
