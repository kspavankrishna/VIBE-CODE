// Finds generated files, the map each one points at and the original sources a map leaves out.

type stats
@module("node:fs") external statSyncRaw: (string, {"throwIfNoEntry": bool}) => option<stats> = "statSync"
@send external isFile: stats => bool = "isFile"
@send external isDirectory: stats => bool = "isDirectory"
@get external size: stats => float = "size"

type dirent = {name: string}
@send external entryIsDirectory: dirent => bool = "isDirectory"
@send external entryIsFile: dirent => bool = "isFile"
@module("node:fs")
external readdirSync: (string, {"withFileTypes": bool}) => array<dirent> = "readdirSync"
@module("node:fs") external readFileRaw: (string, string) => string = "readFileSync"
@module("node:fs") external realpathSync: string => string = "realpathSync"
@module("node:path") external joinPath: (string, string) => string = "join"
@module("node:path") external resolvePath: (string, string) => string = "resolve"
@module("node:path") external dirname: string => string = "dirname"
@module("node:path") external basename: string => string = "basename"
@module("node:path") @val external separator: string = "sep"
@module("node:url") external fileUrlToPath: string => string = "fileURLToPath"
@val external decodeUri: string => string = "decodeURIComponent"

type buffer
@val external bufferFrom: (string, string) => buffer = "Buffer.from"
@send external bufferToString: (buffer, string) => string = "toString"

type reference = {
  url: string,
  // Code after the comment. Engines and tools disagree on whether the comment still counts.
  followedByCode: bool,
}

type located =
  | Inline(string)
  | Referenced(string)
  // No comment, but file.js.map sits next to file.js.
  | Unlinked(string)
  | Missing(string)
  | Remote(string)
  | BadInline(string)
  | NoMap

// Browsers strip a byte order mark before counting columns.
let readText = path => {
  let text = readFileRaw(path, "utf8")
  text->String.startsWith("\uFEFF") ? text->String.slice(~start=1) : text
}

let statOf = path =>
  switch statSyncRaw(path, {"throwIfNoEntry": false}) {
  | exception JsExn(_) => None
  | found => found
  }

let isFileAt = path => statOf(path)->Option.mapOr(false, isFile)

let isBundle = name => /\.(js|mjs|cjs|css)$/i->RegExp.test(name)

let rec walk = (path: string, out: array<string>): unit =>
  readdirSync(path, {"withFileTypes": true})
  ->Array.toSorted((a, b) => String.compare(a.name, b.name))
  ->Array.forEach(entry => {
    let full = joinPath(path, entry.name)
    if entry->entryIsDirectory {
      if entry.name != "node_modules" && entry.name != ".git" {
        walk(full, out)
      }
    } else if entry->entryIsFile && isBundle(entry.name) {
      out->Array.push(full)
    }
  })

// A .map argument means "the file this map belongs to".
let discover = (paths: array<string>): result<array<string>, string> => {
  let out = []
  let problem = ref(None)
  paths->Array.forEach(path =>
    switch statOf(path) {
    | None => problem := Some(`${path}: no such file or directory`)
    | Some(found) if found->isDirectory => walk(path, out)
    | Some(_) => out->Array.push(path->String.replaceRegExp(/\.map$/, ""))
    }
  )
  switch problem.contents {
  | Some(message) => Error(message)
  | None => Ok(Set.fromArray(out)->Set.values->Array.fromIterator)
  }
}

let onlyCommentsFrom = (text: string, start: int): bool => {
  let length = String.length(text)
  let at = ref(start)
  let clean = ref(true)
  while clean.contents && at.contents < length {
    let code = String.charCodeAtUnsafe(text, at.contents)
    if code <= 32 || code == 0xa0 || code == 0x2028 || code == 0x2029 {
      at := at.contents + 1
    } else if text->String.startsWithFrom("//", at.contents) {
      let end = text->String.indexOfFrom("\n", at.contents)
      at := (end < 0 ? length : end)
    } else if text->String.startsWithFrom("/*", at.contents) {
      let end = text->String.indexOfFrom("*/", at.contents + 2)
      at := (end < 0 ? length : end + 2)
    } else {
      clean := false
    }
  }
  clean.contents
}

// The last magic comment of the form //# key=value or /*# key=value */. Values with quotes
// or template holes are code that builds such a comment, as every bundler contains.
let findMagicComment = (text: string, key: string): option<reference> => {
  let needle = key ++ "="
  let found = ref(None)
  let from = ref(String.length(text))
  while found.contents == None && from.contents >= 0 {
    let at = text->String.lastIndexOfFrom(needle, from.contents)
    from := at - 1
    if at >= 4 {
      let opener = text->String.slice(~start=Math.Int.max(0, at - 8), ~end=at)
      let block = /\/\*[#@][ \t]*$/->RegExp.test(opener)
      if block || /\/\/[#@][ \t]*$/->RegExp.test(opener) {
        let start = at + String.length(needle)
        let end = ref(start)
        while (
          end.contents < String.length(text) &&
          String.charCodeAtUnsafe(text, end.contents) > 32 &&
          !(block && text->String.startsWithFrom("*/", end.contents))
        ) {
          end := end.contents + 1
        }
        let url = text->String.slice(~start, ~end=end.contents)
        if url != "" && !(/["'`\\]|\$\{/->RegExp.test(url)) {
          let after = if block {
            let close = text->String.indexOfFrom("*/", end.contents)
            close < 0 ? String.length(text) : close + 2
          } else {
            end.contents
          }
          found := Some({url, followedByCode: !onlyCommentsFrom(text, after)})
        }
      }
    }
  }
  found.contents
}

let decodeDataUrl = (url: string): option<string> =>
  switch url->String.indexOf(",") {
  | -1 => None
  | comma =>
    let body = url->String.slice(~start=comma + 1)
    if url->String.slice(~start=0, ~end=comma)->String.toLowerCase->String.endsWith(";base64") {
      Some(bufferFrom(body, "base64")->bufferToString("utf8"))
    } else {
      switch decodeUri(body) {
      | exception JsExn(_) => None
      | text => Some(text)
      }
    }
  }

let locateMap = (bundlePath: string, reference: option<reference>): located =>
  switch reference {
  | None =>
    let sibling = bundlePath ++ ".map"
    isFileAt(sibling) ? Unlinked(sibling) : NoMap
  | Some({url}) if /^data:/i->RegExp.test(url) =>
    switch decodeDataUrl(url) {
    | Some(text) => Inline(text)
    | None => BadInline("the data: URL cannot be decoded")
    }
  | Some({url}) =>
    let bare = url->String.replaceRegExp(/[?#].*$/, "")
    let path = switch decodeUri(bare) {
    | exception JsExn(_) => bare
    | decoded => decoded
    }
    let folder = dirname(bundlePath)
    let besideBundle = joinPath(folder, basename(path))
    if /^([a-z][a-z0-9+.-]*:)?\/\//i->RegExp.test(path) {
      // Uploaded builds point at a CDN. The local copy is the one being shipped.
      isFileAt(besideBundle) ? Referenced(besideBundle) : Remote(url)
    } else if path->String.startsWith("/") {
      isFileAt(besideBundle) ? Referenced(besideBundle) : Missing(path)
    } else {
      let target = joinPath(folder, path)
      isFileAt(target) ? Referenced(target) : Missing(target)
    }
  }

let maxSourceBytes = 20_000_000.

// Reads a source the map does not embed. Only files under root are opened, because the path comes
// from the map and a downloaded map must not choose what gets read.
let readSource = (~root: string, ~base: string, source: string): option<string> => {
  let local = if /^file:/i->RegExp.test(source) {
    switch fileUrlToPath(source) {
    | exception JsExn(_) => None
    | path => Some(path)
    }
  } else if source == "" || /^[a-z][a-z0-9+.-]+:/i->RegExp.test(source) {
    None
  } else {
    Some(resolvePath(base, source))
  }
  switch local {
  | None => None
  | Some(path) =>
    switch statOf(path) {
    | Some(found) if found->isFile && found->size <= maxSourceBytes =>
      switch (realpathSync(path), realpathSync(root)) {
      | exception JsExn(_) => None
      | (realPath, realRoot) =>
        let prefix = realRoot->String.endsWith(separator) ? realRoot : realRoot ++ separator
        if realPath->String.startsWith(prefix) {
          switch readText(realPath) {
          | exception JsExn(_) => None
          | text => Some(text)
          }
        } else {
          None
        }
      }
    | _ => None
    }
  }
}
