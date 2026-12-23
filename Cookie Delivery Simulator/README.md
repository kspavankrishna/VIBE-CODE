# Cookie Delivery Simulator

An Elm cookie jar that behaves like a browser and tells you why. Describe a login, an OAuth callback, an embedded widget or a logout as a small JSON file and it shows which cookies were sent, which were held back, which Set-Cookie lines were refused and the exact reason for each, in Chromium, Firefox and Safari side by side.

**Language:** Elm | **Lines:** 4215 | **Added:** 2026-12-22

## What this solves

Cookie bugs are quiet. The browser drops a cookie, the server sees an anonymous request and nobody gets an error. These are the ones I see again and again:

- **Logout does not log the user out.** The login set `sid` with `Domain=example.com`. The logout clears `sid` without a Domain. The browser treats those as two different cookies, deletes nothing and keeps the session alive.
- **OAuth or SAML login fails for some users only.** The identity provider returns with a cross-site POST. The state cookie has no SameSite attribute, so Chromium sends it for two minutes and then stops. Fast users get in. Anyone who had to find their phone for a second factor does not.
- **It works in Chrome and fails in Safari.** A widget in an iframe sets a third party cookie. One browser sends it, one blocks it and one keeps it in a separate jar for each top level site.
- **The API call has no cookie.** `fetch` to another subdomain is same-site but not same origin, so the default credentials mode sends nothing and also ignores Set-Cookie on the response.
- **The login cookie vanishes on other pages.** It was set from `/api/login` without a Path, so it only applies under `/api`.
- **A cookie named `__Host-session` is never stored.** The line has no `Path=/`.

DevTools can show you one request in one browser on your own machine. It cannot show you what happens three minutes later, in the browser you do not have installed, or in CI before you ship. This can.

## Why I built it

Most cookie libraries answer a narrower question. They parse a header or they act as a jar for an HTTP client. An HTTP client has no top level page, no iframe, no initiator and no cross-site POST, so it cannot reproduce any of the bugs above. A jar that silently drops a cookie is also no help when the question is why it was dropped.

I wanted three things in one place: the real storage and retrieval rules, an explanation for every decision and a way to pin the behaviour down in a test so it does not come back.

Elm fits this well. The simulator is a pure function from a scenario to a report. There is no clock and no network. Time moves only when a step says so, which means that a test about the two minute rule gives the same answer every time.

## When to use it

- Before you change SameSite, Domain, Path or a cookie name in production.
- When a login flow through an identity provider fails now and then and nobody can reproduce it.
- When you move an app to a new subdomain, or split the frontend and the API across hosts.
- When your product runs inside an iframe on customer sites and you need to know what third party cookie blocking does to it.
- In CI, with a scenario file for login, refresh and logout, so that a middleware upgrade cannot quietly change the cookie attributes.
- When an AI coding agent edits your auth code and you want a check that does not depend on reading the diff carefully.

It is not a browser. It does not run your JavaScript, follow CORS rules or send any traffic.

## How it works

A scenario is a list of steps that share one jar. `run` replays them from `emptyJar`, once per browser profile. A step can have redirects and every redirect hop is judged as its own request.

**Storing.** `storeCookie` handles one Set-Cookie line. `parseSetCookie` splits it the way browsers do, including nameless cookies, the 4096 byte limit on name plus value and the 1024 byte limit on attributes. `resolveDomain` decides between a host-only and a shared cookie and refuses public suffixes. `resolveExpiry` lets Max-Age win over Expires and caps the lifetime at 400 days. Then three checks run:

- `contextProblems` looks at where the response came from: plain http, cross-site frames, third party blocking and credentials mode.
- `prefixProblems` covers `__Secure-`, `__Host-`, `__Http-` and `__Host-Http-`, along with the trick of hiding a prefix in the value of a nameless cookie.
- `jarProblems` stops plain http from shadowing a Secure cookie and stops scripts from touching an HttpOnly one.

You get every reason that applies, not just the first. Fixing one attribute only to meet the next refusal is a slow way to work.

**Sending.** `retrieve` picks the cookies for a request and puts them in header order, longest Path first and then oldest first. For each cookie of the same site that stayed behind it returns a list of `WithheldReason` values. `isSameSiteRequest` checks the initiator, the top level page and every frame in between. `credentialsAllowed` follows the fetch rule that same-origin credentials stop for good once a redirect leaves the origin.

**Partitions.** `partitionKey` holds the top level site plus a flag for a cross-site ancestor. Cookies with Partitioned live in the jar for that key. A profile that isolates third party cookies uses the same mechanism without being asked.

**Method rewrites.** `followRedirects` turns a POST into a GET after a 301, 302 or 303. It keeps the method after a 307 or 308. This matters because a Lax cookie that is missing on the POST callback comes back on the GET that follows it.

**Findings.** Beyond your own expectations, these problems are reported with a fix:

| Code | Severity | Meaning |
|---|---|---|
| `deletion-missed` | high | A deletion matched no cookie and a live copy survived |
| `deletion-rejected` | high | The browser refused the line that should delete the cookie |
| `cookie-tossing` | high | Another host planted a cookie with the same name |
| `joined-set-cookie` | high | Two Set-Cookie headers were merged with a comma |
| `header-too-large` | high | The Cookie header passes `maxHeaderBytes`, 8192 by default |
| `duplicate-name` | medium | Two copies with different Path or Domain go out together |
| `lax-post-grace` | medium | The cookie was sent only because it is under two minutes old |

For a missed deletion, `deletionHeader` writes the Set-Cookie line that really removes the live cookie. `storeFindings` looks at the response as a whole. Clearing a cookie twice with different attributes to be safe does not raise a false alarm. Neither does rotating a session in one response.

**Browser profiles.** The three presets are plain `Config` records:

| Setting | `chromium` | `firefox` | `safari` |
|---|---|---|---|
| No SameSite attribute means | Lax | None | None |
| Third party cookies | allowed | isolated per top level site | blocked |
| Partitioned | yes | yes | yes |
| Scheme counts for same-site | yes | no | no |
| SameSite=None requires Secure | yes | yes | no |
| Secure cookies on http://localhost | yes | yes | no |
| Lifetime cap for document.cookie | 400 days | 400 days | 7 days |
| `__Http-` prefixes | yes | no | no |

## Usage

You need Elm 0.19.1 and Node. Build once inside the folder:

```
elm make CookieDeliverySimulatorCli.elm --optimize --output=cookie.js
node CookieDeliveryRunner.js OauthLogoutScenario.json
```

`OauthLogoutScenario.json` contains two real bugs on purpose. This is part of what it prints:

```
[2 identity provider posts back] Tue, 22 Dec 2026 10:03:00 GMT
  POST https://app.example.com/auth/callback
  top level navigation, cross-site
  sent: nothing

HIGH deletion-missed in step 5 sign out
  This response tried to delete sid and the browser kept it. The live cookie is Domain=example.com and the deletion was host-only on app.example.com.
  Fix: Send Set-Cookie: sid=; Max-Age=0; Path=/; Domain=example.com; Secure; HttpOnly; SameSite=Lax

== browser differences ==
  step 2 identity provider posts back: oauth_state is sent in firefox, safari and not in chromium
```

Use `--json` for machine output and `-` to read the scenario from stdin. The exit code is 0 for a pass, 1 for a failed expectation or a finding at the `failOn` level and 2 for a scenario that cannot be read.

A scenario of your own looks like this:

```json
{
  "profiles": ["chromium", "safari"],
  "start": "Tue, 22 Dec 2026 10:00:00 GMT",
  "publicSuffixes": ["internal.example"],
  "failOn": "high",
  "steps": [
    {
      "label": "login",
      "navigate": "https://app.example.com/login",
      "setCookie": ["__Host-sid=demo; Path=/; Secure; HttpOnly; SameSite=Lax"],
      "expect": { "stored": "__Host-sid" }
    },
    {
      "label": "link from an email",
      "after": "10m",
      "navigate": "https://app.example.com/inbox",
      "from": "https://mail.example.org/",
      "expect": { "sentExactly": ["__Host-sid"] }
    }
  ]
}
```

Each step has exactly one of these keys:

| Key | What it is | Notes |
|---|---|---|
| `navigate` | A top level navigation | `from` is the page that started it. Leave it out for a typed URL |
| `frame` | An iframe load | Needs `page`, the top level document |
| `fetch` | A fetch or XHR | Needs `page`. `credentials` defaults to `same-origin` |
| `load` | An image, script or stylesheet | Needs `page`. `credentials` defaults to `include` |
| `script` | document.cookie | Uses `write` instead of `setCookie`, then reads back |

All steps accept `label`, `after`, `expect` and `expectIn`. `after` takes seconds or text such as `90s`, `5m`, `2h` or `10d`. Every step except `navigate` accepts `frames`, the frames between the page and the caller with the outermost first. All steps except `script` accept `method`, `setCookie` and `redirects`. A redirect has a `status`, a `url` and its own `setCookie` and `expect`.

`expect` accepts `sent`, `notSent`, `sentExactly`, `stored` and `notStored`. `expectIn` replaces it for one browser, for example `"expectIn": { "safari": { "notStored": "widget" } }`.

`config` overrides a setting in every selected profile. It accepts `thirdParty` (`allow`, `block` or `isolate`), `unspecifiedSameSite` (`lax` or `none`), `laxPostGraceSeconds`, `considerRedirectChain`, `partitionedSupported`, `schemefulSameSite`, `trustLocalhost` and `maxHeaderBytes`. Setting `thirdParty` to `block` is a quick way to see what breaks when third party cookies go away.

You can also use the module directly inside an Elm app:

```elm
import CookieDeliverySimulator as Cookies
import Json.Decode as Decode

explain : String -> String
explain json =
    case Decode.decodeString Cookies.scenarioDecoder json of
        Ok scenario ->
            Cookies.renderReport scenario (Cookies.run scenario)

        Err problem ->
            Decode.errorToString problem
```

To run the self check, which has 94 cases:

```
elm make CookieDeliverySimulatorSelfCheck.elm --output=check.js
node -e 'const {Elm}=require("./check.js");const a=Elm.CookieDeliverySimulatorSelfCheck.init();a.ports.report.subscribe(console.log);a.ports.start.send(null)'
```

## Notes

- **Profiles are a model, not a promise.** Browsers change cookie rules often and users change settings. The presets follow my reading of the default behaviour in late 2026. Safari only gained lasting Partitioned support in 26.2, so set `partitionedSupported` to false to check older versions. If a result decides something important, confirm it in the real browser.
- **The rules follow the RFC 6265bis model from the IETF HTTP working group.** An overwritten cookie keeps its creation time, as that model says. Chromium differs in some cases, so treat the two minute grace period as a warning and never as something to build on.
- **Public suffixes.** The built in list is short: common country suffixes and popular hosting domains such as github.io and vercel.app. Add your own in `publicSuffixes`, or pass the text of the full Public Suffix List as one string.
- **Typos do not pass.** Unknown fields are errors. An expectation that a cookie is absent is also an error when no step ever sets a cookie with that name, because that test could never fail.
- **Values stay private.** Reports hold cookie names and never values. URLs are shown without the query string. `cookieHeader` and `deletionHeader` are library functions for your own code and `cookieHeader` does return values.
- **Reachable cookies only.** `stored` and `notStored` count cookies that the request in that step could use. A cookie in another partition or on another host does not count.
- **Not modelled.** CORS, mixed content blocking, storage access grants, tracker lists, the Priority attribute and the separate size limit for each partition. Hosts must be written in punycode.
- **How it was tested.** I built it with the Elm 0.19.1 compiler and all 94 checks passed. The build machine could not reach the Elm package site, so that run used a small local stand-in for `elm/core` and `elm/json` with the same function signatures. Run the self check once after your first build with the published packages.

Fork it, write down the login bug that cost you a day and keep that scenario in CI.
