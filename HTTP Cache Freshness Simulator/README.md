# HTTP Cache Freshness Simulator

Feed it a recorded HTTP request and response and it tells you exactly what a browser or CDN cache will do with that response, second by second. It follows RFC 9111, RFC 5861 and RFC 9213 (CDN-Cache-Control), flags the headers that leak or silently do nothing. It also runs as a CI gate with expectations.

**Language:** Haxe | **Lines:** 1764 | **Added:** 2026-11-30

## What this solves

Every team that ships an API, a docs site or an edge rendered app ends up arguing about cache headers. Someone sets `Cache-Control: public, s-maxage=300, stale-while-revalidate=60` and assumes users get instant responses while the CDN refreshes in the background. Someone else adds `CDN-Cache-Control` so the CDN can cache while the browser does not. A third person copies `Expires: 0` from an old Stack Overflow answer. Nobody can say for sure what a cache does at second 301.

The question is precise and the rules are written down, but they are spread over four RFCs and full of traps:

- `s-maxage` carries the semantics of `proxy-revalidate` (RFC 9111 section 5.2.2.10). Under the strict reading a shared cache may not serve that response stale at all, so `stale-while-revalidate` next to `s-maxage` does nothing in a cache that follows the spec. Many CDNs apply it anyway. Which behaviour you get depends on the cache.
- `CDN-Cache-Control` and other targeted fields replace both `Cache-Control` and `Expires` for the cache they target (RFC 9213). That means `Cache-Control: private` or `no-store` stops applying at the CDN. Correct when you meant it, a data leak when you did not.
- Targeted fields are Structured Field Dictionaries. `CDN-Cache-Control: Max-Age=600` is invalid because keys must be lowercase. The CDN ignores the whole field and falls back to `Cache-Control` without telling you.
- In `Cache-Control`, a repeated directive should use the first value. In a Structured Field, the last value wins. Same directive name, opposite rule.
- An invalid `Expires` such as `0` must be read as a time in the past. An invalid `max-age` should make the response stale. Both are easy to get wrong in a quick script.
- Age is not "now minus Date". RFC 9111 section 4.2.3 combines the upstream `Age` header, the apparent age from `Date` and the request round trip. A response that came through two proxies can arrive with half its lifetime already gone.
- A response with no explicit expiry can still be cached for a day through heuristic freshness based on `Last-Modified`.
- A shared cache must not store a response to a request with `Authorization` unless the response says `public`, `s-maxage` or `must-revalidate`. And when it does store it, everyone with the same cache key gets that body.

This tool implements those rules as a model, replays any number of recorded exchanges against it and prints a timeline of cache states. It also lints the headers for the mistakes above and lets you pin expected behaviour so a header change that breaks caching fails the build.

## Why I built it

I kept losing hours on cache bugs that were obvious in hindsight. An agent dashboard that showed one user another user's session because a `Set-Cookie` header rode along on a public response. A pricing page that never served stale during an origin blip because `s-maxage` quietly disabled `stale-if-error` in a strict cache. A docs site that kept showing an old page for a day because it had no `Cache-Control` at all and the heuristic kicked in.

Curl and browser devtools show you what one request did at one moment. They do not tell you what happens 90 seconds later. They do not say what a different cache in the chain will do or what changes when the origin is down. I wanted a deterministic answer I could put in a pull request and in CI, with no network access and no running CDN.

I wrote it in Haxe because the same source compiles to a JVM jar for build pipelines, to a native binary through C++ or HashLink. It also runs through the Haxe interpreter on a laptop. The logic does not depend on any target library, so the behaviour is identical everywhere. Dates are parsed and formatted with exact civil calendar math rather than the host date library, which removes time zone and 2038 surprises from the results.

## When to use it

- Before you change cache headers on an API, a static site or an SSR route, to see the full timeline of what browsers and CDNs will do.
- In CI, with a fixtures file of recorded exchanges and `expect:` lines, so a header refactor cannot silently turn a cached route into an uncached one or a private one into a shared one.
- When you debug stale content, to work out whether the copy was fresh, served under `stale-while-revalidate`, served because the client accepted stale or revalidated.
- When you move to `CDN-Cache-Control` or a vendor targeted field, to check the field parses and to see which `Cache-Control` directives you just stopped applying at the edge.
- When you review a response for privacy, to catch `Set-Cookie` and `Authorization` combinations that a shared cache can hand to the next user.

It is not a proxy or a load tester. It does not fetch URLs. You give it headers you captured with curl, a HAR export or your framework's test client. It answers from the spec.

## How it works

The input is a plain text file. Each exchange has settings such as `name:`, `cache:`, `targets:`, `profile:`, `request-time:`, `response-time:`, `probe:` and `expect:`. Lines starting with `>` are the storing request (the first one may be a request line like `GET /path`), lines starting with `<` are the response (the first one is the status line) and lines starting with `>>` are headers of a later request that wants to reuse the stored copy. Exchanges are separated by a line of `===`. `ExchangeReader.read` parses this and throws an error with file and line for anything it cannot read.

For each exchange the `Model` class makes the same decisions a cache makes, in order:

1. `readClock` parses `Date` with `HttpDate.parse`, which accepts IMF-fixdate plus the obsolete RFC 850 and asctime forms required by RFC 9110 and rejects impossible dates. `request-time` and `response-time` may be absolute HTTP dates or offsets from `Date` such as `+2` or `-30s`. It reads `Age` and computes `apparentAge`, `responseDelay` and `initialAge` exactly as RFC 9111 section 4.2.3 describes. A `Date` ahead of the response time by more than the skew tolerance is flagged.
2. `selectPolicy` parses `Cache-Control` with `CacheControlParser.parse`, a tolerant parser for the token and quoted string grammar that reports whitespace and junk instead of crashing. For a shared cache with `targets`, it walks the target list in order and parses each field with `SfParser.dictionary`, a full RFC 8941 Dictionary parser covering integers, decimals, strings, tokens, byte sequences, booleans, dates, inner lists and parameters. The first valid targeted field becomes the policy. An invalid one is skipped with a `targeted-invalid` finding.
3. `decideStorage` applies RFC 9111 section 3: cacheable method, final status, `must-understand`, `no-store` in the response or request, unqualified `private` in a shared cache, the `Authorization` rule and the need for some explicit permission or a heuristically cacheable status from `HEURISTIC_STATUS`. The reason is kept so the report can say why a response was not stored.
4. `computeLifetime` picks the freshness lifetime: `s-maxage` (shared only), then `max-age`, then `Expires` minus `Date`, then the heuristic. Invalid values are treated as stale. Delta seconds above 2147483648 are clamped to `DELTA_CAP` as section 1.2.2 requires. The heuristic uses `--heuristic-fraction` of `Date` minus `Last-Modified`, bounded by `--heuristic-cap`.
5. `staleRules` records what forbids serving stale (`no-cache`, `must-revalidate`, `proxy-revalidate` and, under the `rfc` profile, `s-maxage`) and reads `stale-while-revalidate` and `stale-if-error`. It also picks the validator (`ETag`, weak `ETag` or `Last-Modified`) and reads `Vary`.
6. `nextRequest` reads the `>>` headers: `no-cache`, `max-age`, `min-fresh`, `max-stale` with or without a value, `only-if-cached`, `stale-if-error` and the old `Pragma: no-cache` fallback.
7. `lint` and `lintSet` produce findings. Duplicate directives with different values, typos matched against `RESPONSE_DIRECTIVES` and `REQUEST_DIRECTIVES` with an edit distance check (so `s-max-age` suggests `s-maxage`), request directives in responses, `Set-Cookie` on a shared cacheable response, `Authorization` with `public`, `Vary: *`, high cardinality `Vary` from `HIGH_CARDINALITY_VARY`, `must-revalidate` or `no-cache` with no validator, stale directives that are blocked, `public` with `private`, `immutable` on a short lifetime and more.

`Model.probe` then answers one question: a request arrives this many seconds after the response was received, what happens? The states are `fresh`, `stale-while-revalidate`, `max-stale`, `revalidate` (conditional request with a validator), `refetch` (no validator, full download), `only-if-cached-504`, `not-stored` and `never-reused` (for `Vary: *`). For anything that goes to the origin it also reports `serve-stale` or `error` for the case where the origin fails, using the larger of the response and request `stale-if-error` windows. Windows from `stale-while-revalidate` and `stale-if-error` run for exactly that many seconds after the response turns stale. `max-stale=N` accepts staleness up to and including N, which matches the "no more than" wording.

Without `probe:` lines, `defaultProbes` picks the boundaries that matter: arrival, the last fresh second, the first stale second and the edges of every stale window. `Model.check` compares `expect:` lines against the model. Keys are `storable`, `lifetime` (any duration such as `300` or `5m`), `source` (`s-maxage`, `max-age`, `expires`, `heuristic`, `none` or `invalid`), `policy` (the field in charge) and a probe time such as `75` or `75/error`.

The two profiles differ in one place on purpose. `rfc` follows section 5.2.2.10 and blocks stale serving when `s-maxage` is present in a shared cache. `cdn` models caches that apply `stale-while-revalidate` and `stale-if-error` next to `s-maxage`. Run both when you are not sure which one your CDN is.

## Usage

Build a jar with the bundled `Build.hxml` (the JVM target needs the `hxjava` haxelib):

```bash
haxelib install hxjava
haxe Build.hxml
java -jar HttpCacheFreshnessSimulator.jar Exchanges.txt
```

Or run it straight through the Haxe interpreter with no build step:

```bash
haxe --run HttpCacheFreshnessSimulator Exchanges.txt
```

A minimal exchange file:

```text
name: catalog API behind a CDN
cache: shared
targets: CDN-Cache-Control
response-time: +1
> GET /api/catalog
< HTTP/1.1 200 OK
< Date: Mon, 30 Nov 2026 10:00:00 GMT
< Cache-Control: no-store
< CDN-Cache-Control: max-age=60, stale-while-revalidate=30, stale-if-error=600
< ETag: "v42"
expect: lifetime=60
expect: 59=stale-while-revalidate
expect: 89/error=serve-stale
```

The report for that exchange shows the policy field in charge, the storage decision, a 60 second lifetime with 1 second of initial age, a fresh window of 59 seconds and a probe table where second 59 is `stale-while-revalidate` and second 89 is `revalidate` with `serve-stale` on origin error. It also warns that `CDN-Cache-Control` overrides `no-store` for the CDN.

Options:

```text
--json                     machine readable report on stdout
--profile rfc|cdn          rfc is the default
--fail-on error|warn|never findings at or above this severity make the exit code 1 (default error)
--heuristic-fraction F     default 0.1
--heuristic-cap D          default 1d
--skew-tolerance D         default 5s
```

Pass `-` as a file name to read from stdin. Exit code 0 means every expectation passed and no finding reached `--fail-on`. Exit code 1 means a failed expectation or such a finding. Exit code 2 means bad input or a bad option, with the file and line in the message.

The bundled `Exchanges.txt` has eight cases: a CDN targeted field, the `s-maxage` versus `stale-while-revalidate` trap under both profiles, a session cookie on a public response, an authorized request, a directive typo with `Expires: 0`, an invalid targeted field and a browser reload of a heuristically cached page. All expectations pass. The run exits 1 on purpose because the session cookie case is a real `set-cookie-shared` error.

## Notes

- Times are whole seconds, the same resolution HTTP uses. All arithmetic is in Float with explicit flooring, so huge `max-age` values and dates far in the future behave the same on every target.
- The model covers one stored response and later reuse of it. It does not simulate request collapsing, cache key normalisation or vendor specific rules such as forced TTLs, which live outside the protocol.
- Qualified `no-cache="field"` follows RFC 9111 and allows reuse without the field. Several caches treat it as plain `no-cache`. The tool reports an info finding so you know the difference exists.
- In a targeted field, a known delta directive with the wrong type (a string instead of an Integer) is treated as invalid. The field itself stays in charge. That is my reading of RFC 9213 and the finding says so.
- `POST` responses are reported as not stored. The spec allows reuse with explicit freshness and a matching `Content-Location`, but general purpose caches do not do it.
- Example header values in `Exchanges.txt` are placeholders. Keep it that way when you add your own captures: strip real cookies and tokens before you commit fixtures.
