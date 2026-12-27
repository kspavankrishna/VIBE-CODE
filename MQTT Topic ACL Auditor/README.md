# MQTT Topic ACL Auditor

A static analyzer for Mosquitto `acl_file` rules. It proves which MQTT topics each client can publish to and read, finds the rules that do nothing or leak one device's topics to another and shows what a change to the file really changes. Every finding about access comes with a concrete topic you can try on your own broker.

**Language:** Haxe | **Lines:** 1998 | **Added:** 2026-12-26

## What this solves

An MQTT broker for an IoT fleet usually has one file that decides who may touch what. In Mosquitto it is the `acl_file`. The format looks trivial: a few `user`, `topic` and `pattern` lines. The way the broker evaluates those lines is not what most people assume when they write them.

These are real behaviours of Mosquitto 2.0, taken from its source and confirmed against a running broker:

- **A pattern deny does not beat a user allow.** The broker finishes the client's own `topic` lines before it looks at `pattern` lines. So `pattern deny devices/+/secrets` does nothing to a user who has `topic read devices/#`.
- **Topic lines above the first `user` line are not global defaults.** They apply to anonymous clients only. A client that logs in gets nothing from them.
- **`%c` is chosen by the client.** The client id is free text in the CONNECT packet. With `pattern readwrite devices/%c/#` any client that can connect can become any device.
- **A slash inside an identity adds a topic level.** A client that calls itself `pump-7/x` gets `devices/pump-7/x/#` from that same pattern, which sits inside the topics of `pump-7`.
- **`%u` and `%c` in a `topic` line are plain text.** The broker expands them in `pattern` lines only and gives no warning.
- **SUBSCRIBE always succeeds.** Mosquitto accepts the subscription and then drops the messages the client may not read. The device sees a good SUBACK and silence.
- **Remarks at the end of a line become part of the topic.** `topic read plant/a // press line` grants a topic with spaces and slashes in it.

Testing an ACL by hand with `mosquitto_pub` and `mosquitto_sub` only covers the topics you thought of. Wildcards mean there are endlessly many topics you did not think of. This tool answers for all of them.

## Why I built it

Every ACL review I have seen works the same way. Somebody reads the file from top to bottom, holds the wildcards in their head and says it looks fine. It holds up at ten lines. At two hundred lines with three teams adding users it is a guess.

There are plenty of small scripts that check whether one topic matches one filter. They do not help with the question that matters in a review: is there any topic, anywhere, that device A can write and that belongs to device B? A yes needs an example and a no needs a proof. That is a problem about sets of strings and it has an exact answer, so I wrote the version that computes it.

I also wanted the diff. A reordered ACL file can look like a huge change and mean nothing. A one character edit can open the whole fleet. A pull request should say which clients gained access to which topics and nothing else.

## When to use it

- In CI on the repository that holds your Mosquitto config, so an ACL change that opens cross device access fails the build.
- In review, with `diff`, to see the exact access gained and lost between two versions of the file.
- During debugging, with `explain`, when a device subscribes fine and never receives a message.
- Before a security audit or customer questionnaire on tenant isolation, to have a proof instead of an opinion.
- When cleaning up an old file, to find the lines that can be deleted without changing access for anybody.

It is the wrong tool if your rules live in the Mosquitto dynamic security plugin, in an HTTP or SQL auth plugin, in EMQX, HiveMQ or VerneMQ or in AWS IoT policies. Those have different evaluation rules and this does not model them.

## How it works

**Parsing.** `AclFile` copies the broker's tokenizer, not the manual. Only spaces separate words, a comment must start in column one and everything after the access word is topic. If a line would make the broker refuse the file, it throws `AclSyntaxError` with the line number and a hint. It does not skip the line and carry on.

**One automaton per client.** `ClientView` takes the rules that apply to one `Identity`, expands `%c` and `%u` with `TopicText.substitute` and puts them in the order the broker checks them: own denies, own allows, pattern denies, pattern allows. `TopicAutomaton` then compiles all those filters into one automaton over characters. Each state remembers which filters match the text read so far. Characters that no filter mentions behave identically, so one symbol called `OTHER` stands for all of them. That makes an endless set of topics finite.

The MQTT corner cases are in the automaton itself: `a/#` matches `a`, `+` matches an empty level and a leading wildcard never matches a topic that starts with `$`.

**Asking questions.** `TopicAutomaton.survey` walks several automata side by side, breadth first. Every combination of rules that any topic can trigger is visited, so when it finds nothing there is nothing. When it finds something, breadth first order gives a shortest topic. `readable` then fills empty levels so you see `devices/x/secrets` and not `devices//secrets`. States are built on demand. If the walk passes `--max-states`, it raises `StateLimitError` and exits with code 2. It never reports a half finished analysis as clean.

**The audit.** `Auditor` creates two made up clients, A and B, that no rule mentions by name. The checks are:

| Code | Severity | Meaning |
|---|---|---|
| `cross-identity-write` | error | An ordinary or anonymous client can publish into topics a pattern sets aside for another client |
| `cross-identity-read` | warning | The same for reading, which is sometimes intended |
| `identity-injection` | error for `%c`, warning for `%u` | An id with a slash in it reaches another client's topics |
| `reserved-tree-injection` | error for `%c`, warning for `%u` | A client named `$SYS` or `$CONTROL` gets into the broker's own topics |
| `spoofable-client-id` | warning | Allow patterns depend on `%c` |
| `pattern-deny-bypassed` | error | A user's own allow wins over a pattern deny |
| `write-everything` | error | An ordinary or anonymous client can publish anywhere outside the `$` trees |
| `literal-placeholder` | error | `%c` or `%u` in a `topic` line |
| `keyword-as-topic` | error | `topic read` with no topic, which grants a topic called `read` |
| `wildcard-username` | error | A username with `+` or `#` loses every pattern line |
| `broken-expectation` | error | A promise in your contract file does not hold |
| `shadowed-rule` | warning | An allow that is always denied first |
| `anonymous-only-rules` | warning | Topic lines above the first `user` line in a file that has users |
| `space-in-topic` | warning | Whitespace inside the topic, often a trailing remark |
| `redundant-rule` | note | A line that changes no decision |
| `pattern-without-placeholder` | note | A pattern that grants the same topic to every client |
| `split-user-block` | note | The same user appears in two blocks |

`checkDeadRules` treats a rule as dead only when removing it changes no decision for any client it knows about: every named user, an ordinary client, an anonymous one and the clients in your contract. Rules found dead stay removed while the rest are tested, so you can delete all the reported lines at once.

`checkInjection` builds real ids from the literal parts of your patterns and runs each through the same decision code. A report is always a working attack. The list of ids it tries is limited to 64, so silence from this one check is strong evidence and not a proof.

**The contract.** `Contract` reads a JSON file with real clients and what they must or must not reach. `can` has to hold for every topic the filter matches. `cannot` has to hold for every one of them too. Unknown keys are refused, so a typo like `canot` cannot quietly switch a check off.

**The diff.** `AclDiff` compares both files for every named user, an ordinary client, an anonymous one and the contract clients. Changes that come from the same rule are merged into one line with a count of affected clients.

## Usage

You need Haxe 4.3. No haxelib packages are required.

```bash
# audit a file, exit code 1 on any error
haxe --run MqttTopicAclAuditor audit Example.acl

# also check your own promises, fail on warnings, write SARIF for code scanning
haxe --run MqttTopicAclAuditor audit Example.acl --contract ExampleContract.json --fail-on warning
haxe --run MqttTopicAclAuditor audit Example.acl --format sarif > acl.sarif

# what does this change really change? exit code 1 if anybody gained access
haxe --run MqttTopicAclAuditor diff old.acl new.acl

# why does this device get no messages?
haxe --run MqttTopicAclAuditor explain Example.acl --action read \
  --topic devices/pump-7/status --username dashboard
```

If your CI image has no Haxe, compile it once to a single Python or Neko file:

```bash
haxe --main MqttTopicAclAuditor --python MqttTopicAclAuditor.py
python3 MqttTopicAclAuditor.py audit Example.acl
```

Part of the output for the bundled `Example.acl`:

```text
Example.acl:16: error [identity-injection] A client whose client id is "clientB/x" can publish to topics of the client whose client id is "clientB". The slash in the id becomes a topic level.
    proof: devices/clientB/x
    fix:   Use %u, or refuse client ids that contain '/' or start with '$' in an auth plugin.
Example.acl:20: error [pattern-deny-bypassed] This deny does not hold for user "dashboard". The topic line 5 (read devices/#) is checked first and grants read.
    proof: devices/z/secrets
    fix:   Repeat the deny as a topic line next to line 5.
```

A contract file:

```json
{
  "clients": [
    { "name": "thermostat", "username": "thermo-1", "clientId": "thermo-1" }
  ],
  "expect": [
    { "client": "thermostat", "can": "write", "topic": "telemetry/thermo-1/up" },
    { "client": "thermostat", "cannot": "write", "topic": "telemetry/thermo-2/#" }
  ]
}
```

Leave out `username` for an anonymous client. To accept a finding on purpose, put a comment right above the rule:

```text
# acl-auditor: allow cross-identity-read, pattern-without-placeholder
pattern read telemetry/#
```

Exit codes are 0 for clean, 1 for findings at or above `--fail-on`, for access gained in `diff` or for a denied request in `explain` and 2 for a file, usage or state limit error. `--fail-on` defaults to `error`.

## Notes

- **How it was checked.** `BrokerConformanceTest.hx` starts a real Mosquitto with random ACL files, publishes and subscribes as seven different clients and compares the answers with the model. My runs on Mosquitto 2.0.18 compared 4,704 answers with no mismatch. `AuditorTest.hx` checks the engine against a port of the broker's matcher and against brute force over short topics.
- **Run the tests** with `haxe --run AuditorTest`. You can name suites to run them side by side: `parser`, `matcher`, `decisions1`, `decisions2`, `decisions3`, `deadrules`, `findings` and `contract`. The broker test takes rounds, seed, port and the path to the binary: `haxe --run BrokerConformanceTest 8 31 18831`.
- **Speed.** A file with 2,000 users and 10,000 rules audits in under 10 seconds on the Haxe interpreter. A single user with 1,000 wildcard rules takes about one.
- **Set `--client-id-is-username`** if mosquitto.conf has `use_username_as_clientid true`. The client id then cannot be faked and anonymous clients are refused, so the audit drops both cases. This switch follows the broker source and is not part of the live broker test.
- **What the ACL file cannot tell you.** The tool does not read mosquitto.conf. Findings about anonymous clients only matter when `allow_anonymous` is true. With `per_listener_settings` you should audit each ACL file separately. Bridges skip ACL checks completely in Mosquitto.
- **Named users are assumed to use an ordinary client id.** If a named user connects with a special id that your `%c` patterns care about, add that client to the contract.
- **Broad rules on named users are not flagged.** `topic read #` under `user dashboard` may be exactly what you want. Say what that user must not reach in the contract.
- **`#` does not cover `$SYS`.** A user with `topic read #` still cannot read broker statistics. Add `topic read $SYS/#` if that is what you need.
- **Version.** The rules are those of Mosquitto 2.0. If you run another major version, run the conformance test against your binary first. It takes a minute and tells you whether the model still holds.
