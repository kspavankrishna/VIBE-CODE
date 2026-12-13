# HTTP Structured Field Auditor

One uppercase key in a CDN-Cache-Control header is enough to make a compliant CDN throw the whole header away. Nothing in your logs will tell you. This is a strict RFC 9651 parser, serializer and header checker in Raku. It shows exactly which byte broke a structured HTTP field and what the recipient will do about it.

**Language:** Raku | **Lines:** 1744 | **Added:** 2026-12-13

## What this solves

A growing share of modern HTTP headers are Structured Fields. RFC 8941 defined the format in 2021 and RFC 9651 replaced it in 2024, adding Date and Display String types. New headers are now specified on top of it: Priority (RFC 9218), Cache-Status (RFC 9211), Proxy-Status (RFC 9209), CDN-Cache-Control (RFC 9213), HTTP Message Signatures with Signature-Input and Signature (RFC 9421), Content-Digest and Repr-Digest (RFC 9530), Client-Cert (RFC 9440), Deprecation (RFC 9745), Compression Dictionary Transport (RFC 9842), the RateLimit headers draft and the Idempotency-Key draft.

The format has one property that catches people out. Parsing is all or nothing. If any part of a structured field is malformed, RFC 9651 tells the recipient to fail parsing and ignore the entire field. Older headers like Cache-Control were parsed loosely, so a typo cost you one directive. With structured fields a typo costs you the whole header, silently.

Some real examples this tool catches:

- `CDN-Cache-Control: max-age=600, s-maxage=60, Public` is dropped entirely because keys must be lowercase. The CDN falls back to its default TTL and your origin takes the traffic.
- `Priority: u=9` is parsed fine but the urgency is out of range, so the browser ignores it and uses urgency 3.
- `Deprecation: Sun, 30 Jun 2026 23:59:59 GMT` uses an HTTP date. RFC 9745 expects a structured Date like `@1782863999`, so clients see nothing.
- `Content-Digest: sha-256=:<base64 of a hex string>:` parses, but the digest is 64 bytes instead of 32, so every verifier rejects the body.
- `Signature-Input` covering `"Content-Digest"` in mixed case, covering the same component twice or already expired by the time the request is replayed in a test.
- `Idempotency-Key: ""` is valid syntax and makes every retry collide on one key.
- A `RateLimit` header that reports more remaining requests than the quota declared in `RateLimit-Policy`.

The tool reads a raw header block the way you would copy it from `curl -sD -`, a proxy log or a test fixture. It parses every structured field it knows about, points at the exact offset when parsing fails, reports what the recipient will do as a result, checks the field level rules on top of the syntax and exits non zero so you can put it in CI.

## Why I built it

I kept running into this while debugging caching and request signing for agent traffic. The pattern was always the same. A header looked right to a human, the server returned 200 and the feature quietly did nothing. The cause was a structured field that failed to parse at the edge. The only way to find it was to read the RFC algorithm by hand against the header bytes.

Most languages have a structured field library now, but they answer a narrow question: does this parse and what is the value. They do not tell you that the field will be discarded, which byte to fix, whether the value is canonical, whether a duplicate key silently overwrote an earlier one or whether the parsed value makes sense for that particular header. That last part is where most production bugs live. A Priority urgency of 9 and a SHA-256 digest of the wrong length are both perfectly valid structured fields.

I wrote it in Raku because Raku is very good at text and Unicode, has exact rational numbers built in and runs anywhere Rakudo runs. Exact rationals matter here. RFC 9651 decimals have at most three fractional digits and serialization rounds half to even. Doing that with floats is a classic source of off by one bugs at the third decimal place. Here a decimal is a `Rat` from the moment it is parsed.

## When to use it

- In CI for a service, proxy or CDN config that emits structured headers. Capture the response headers from an integration test and run `check` against them.
- When a feature that depends on a header seems to do nothing. CDN-Cache-Control not taking effect, priority hints ignored, signatures failing verification on the other side.
- When building or reviewing HTTP Message Signatures for bots and agents, including requests tagged `web-bot-auth`. The tool checks component identifiers, duplicate coverage, expiry against a clock, algorithm names and signature lengths against the declared algorithm.
- When writing your own structured field implementation. The `vectors` command runs the JSON test files from the httpwg structured-field-tests suite format. `selftest` runs the built in vectors.
- When normalizing headers in a proxy or a test fixture. `canon` rewrites every known structured field into canonical form and can drop the invalid ones, which shows you exactly what a compliant recipient ends up seeing.

It is not a general HTTP linter. Headers that are not structured fields, like Cache-Control or Set-Cookie, pass through untouched. You can still teach it about your own structured headers with `--field`.

## How it works

**Parsing.** `SF::Parser` is a direct transcription of RFC 9651 section 4.2. It works on code points from `.ords` rather than on Raku graphemes, because Raku treats CR LF as one grapheme and that would hide control characters from the rules. The private methods mirror the spec one to one: `!list`, `!dictionary`, `!inner-list`, `!item`, `!parameters`, `!key`, `!bare-item`, `!number`, `!string`, `!token`, `!bytes`, `!boolean`, `!date` and `!display`. Every failure throws `X::SF::Parse` with the reason and the offset. Its `caret` method prints the value with a pointer under the bad character, clipped around the offset for long values.

The parser enforces the limits that matter in practice. Integers are capped at 15 digits, decimals at 12 integer digits and 3 fractional digits. The whole field is capped at `MAX-FIELD-BYTES` (65536) so a hostile value cannot make the tool do unbounded work. Non ASCII input fails immediately with the code point named.

Some inputs are valid but suspicious. The parser records those as warnings instead of failing: a duplicate dictionary key or parameter (the spec keeps the last value in the original position, which silently overwrites the first), a byte sequence with missing `=` padding and a byte sequence with non zero padding bits. Base64 is decoded by hand in `!b64-decode` so these cases can be told apart instead of being swallowed by a library.

`sf-parse` is the entry point. It joins repeated field lines with a comma, which is what RFC 9110 says a recipient does, then parses. That is why an item field sent on two lines fails with a message about a top level comma.

**Data model.** Integers are `Int`, decimals are `Rat`, strings are `Str`, booleans are `Bool` and byte sequences are `Blob`. Tokens, Dates and Display Strings get small wrapper classes: `SF::Token`, `SF::Date` and `SF::DisplayString`. The display string keeps its UTF-8 bytes, not a `Str`, because Raku normalizes strings and a round trip through `Str` would rewrite non normalized text. Dictionaries and parameters use `SF::OrderedMap`, which keeps insertion order and reports when a key is overwritten.

**Serializing.** `SF::Serializer` implements section 4.1 and `sf-serialize` wraps it. It refuses anything that cannot round trip: integers past `MAX-INTEGER`, decimals with more than 12 integer digits, strings with characters outside printable ASCII, invalid tokens and keys. Floating point `Num` values are refused on purpose, because a float cannot say whether you meant an Integer or a Decimal. Decimals are rounded with `round-half-even` on exact rationals. Bool is checked before Int, since in Raku `Bool` is a subclass of `Int` and getting that order wrong turns `?1` into `1`.

**Header checks.** `read-header-block` reads a request or response header block, skips the start line and HTTP/2 pseudo headers, stops at the first blank line. It flags obsolete line folding and whitespace before the colon, both of which RFC 9112 rejects. `audit` groups lines by field name, parses each known field with its registered type from `%FIELDS`, turns parser warnings into diagnostics, compares the input with its canonical serialization and then runs the field specific check.

The field checks share a small value spec language. `conforms` understands specs like `uint`, `int:0..7`, `str|token` and `bytes`. `check-params` validates a parameter map against a schema, with required keys and a severity for unknown keys. On top of that sit the per field functions: `check-priority`, `check-targeted-cache-control`, `check-signature-input`, `check-signature`, `check-digest`, `check-want-digest`, `check-cache-status`, `check-proxy-status`, `check-ratelimit-policy`, `check-ratelimit`, `check-brand-list`, `check-use-as-dictionary`, `check-available-dictionary` and `check-idempotency-key`.

`check-signature-input` is the most involved. It validates derived components against `@DERIVED-COMPONENTS`, requires a `name` parameter on `@query-param`, rejects uppercase field names, rejects `bs` combined with `sf` or `key`, finds duplicate coverage by comparing the serialized component identifier including its parameters, checks `created` and `expires` against `--now` with `CLOCK-SKEW` of tolerance, warns on algorithms outside `@SIG-ALGS` and applies the extra expectations for `web-bot-auth` tagged signatures.

`cross-check` handles rules that span fields: every Signature label needs a Signature-Input label and the other way round, signature lengths must match the declared algorithm in `%SIG-ALG-LEN`, RateLimit must refer to policies declared in RateLimit-Policy and must not report more remaining than the quota. Critical-CH should be a subset of Accept-CH.

Each diagnostic is a `Diag` with a severity of error, warn or info, a stable code such as `parse-failed`, `priority-urgency`, `digest-length` or `sig-expired`, a message and an optional detail block.

**Conformance.** `run-selftest` runs 79 built in vectors covering numbers, strings, tokens, byte sequences, booleans, dates, display strings, parameters, lists, inner lists, dictionaries, whole field rules and serializer only rounding. `run-vectors` reads files in the httpwg structured-field-tests JSON format with a small grammar based reader, converts parsed values into the suite's JSON shape with `sf-to-test`, builds values from it with `sf-from-test` for serialization cases. It honours `must_fail`, `can_fail` and `canonical`.

## Usage

You need Rakudo. On Debian or Ubuntu `apt-get install rakudo` is enough. No modules are required.

```sh
# Check the structured fields in a captured response
curl -sD - -o /dev/null https://example.com/ | raku HttpStructuredFieldAuditor.raku check

# Check a saved header block, failing CI on warnings too, with a fixed clock for signatures
raku HttpStructuredFieldAuditor.raku check headers.txt --now=1766000000 --fail-on=warn

# Ignore the clock entirely when replaying old fixtures
raku HttpStructuredFieldAuditor.raku check headers.txt --no-clock

# Machine readable output for a pipeline
raku HttpStructuredFieldAuditor.raku check headers.txt --json

# Teach it about your own structured headers
raku HttpStructuredFieldAuditor.raku check headers.txt --field=x-feature-flags=dictionary --field=x-trace-hint=item

# Parse one value, print the canonical form and any warnings
raku HttpStructuredFieldAuditor.raku parse --type=dictionary 'u=1, i'
raku HttpStructuredFieldAuditor.raku parse --type=list '"a";q=1' '"b"' --json

# Rewrite known structured fields into canonical form, dropping the invalid ones
raku HttpStructuredFieldAuditor.raku canon headers.txt --drop-invalid

# Conformance
raku HttpStructuredFieldAuditor.raku selftest
raku HttpStructuredFieldAuditor.raku vectors structured-field-tests/*.json --verbose

# List the fields it knows
raku HttpStructuredFieldAuditor.raku fields
```

A run against a response with a few common mistakes looks like this:

```text
FAIL cdn-cache-control (dictionary, RFC 9213, line 3)
     error parse-failed: keys must be lowercase, 'Public' is not a valid key at offset 26. A recipient following RFC 9651 ignores the entire field
       max-age=600, s-maxage=60, Public
                                 ^
       hint: RFC 9213 fields are parsed strictly, a single bad directive drops the whole field
FAIL priority (dictionary, RFC 9218, line 4)
     error priority-urgency: u must be an integer from 0 to 7, got 9 (an integer). RFC 9218 recipients ignore it and fall back to urgency 3
WARN content-digest (dictionary, RFC 9530, line 6)
     warn digest-deprecated: md5 is marked deprecated in the RFC 9530 registry, send sha-256 or sha-512
```

Exit codes: `0` when nothing at or above the `--fail-on` level was found, `1` when something was, `2` for usage errors or an unreadable file. `parse` exits `1` when the value does not parse.

## Notes

- The tool checks what is in the header bytes. It does not verify signatures or recompute digests. Length and coverage checks catch most of the real mistakes without needing keys or bodies.
- The RateLimit and Idempotency-Key headers are still IETF drafts. Their checks follow the current drafts and are deliberately conservative: unknown parameters are notes, not errors.
- `web-bot-auth` checks are warnings for the same reason. The draft is still moving.
- Header names are matched case insensitively. Field values are not, because structured field keys are lowercase by definition.
- Rakudo compiles the script on every run, so the first second or two is startup. Parsing itself is linear in the size of the value. A 60 KB dictionary with 3500 members parses in about a second.
- When `canon` meets an invalid field without `--drop-invalid` it keeps the original lines and says so on stderr, so it never silently changes meaning.
- Keywords for search: RFC 9651, RFC 8941, HTTP structured fields parser, structured header validator, CDN-Cache-Control not working, Priority header, HTTP message signatures linter, Signature-Input validator, Content-Digest checker, Raku HTTP tools.
