# IAM Access Widening Prover

A Racket command line tool that compares two versions of an AWS IAM policy and answers one question: is there any request the new policy allows that the old one refused? If there is, it prints that request. If there is not, your pull request did not widen access and CI can say so.

**Language:** Racket | **Lines:** 1897 | **Added:** 2026-12-21

## What this solves

IAM policy diffs are hard to review because the text of the change says very little about its effect. Three examples I keep coming back to:

- `BoolIfExists` becomes `Bool` in a Deny on `aws:MultiFactorAuthPresent`. It looks like a tidy up. Requests signed with long lived access keys carry no MFA key at all, so the Deny stops matching them and every `iam:*` action opens up.
- `arn:aws:s3:::reports/*` becomes `arn:aws:s3:::reports*`. One character is gone and `reports-payroll` is now readable.
- `ForAnyValue:StringEquals` becomes `ForAllValues:StringEquals` on `aws:TagKeys`. It reads as stricter. It also passes when the request has no tags.

A linter that looks for `"Action": "*"` sees none of these. A text diff shows them and leaves the reasoning to whoever is reviewing at six in the evening. The AWS policy simulator answers one request at a time, so you need to know the dangerous request before you can ask about it.

This tool finds the request for you. It treats both policies as logic and searches for a request that satisfies "allowed by new and not allowed by old". It runs offline, needs no AWS credentials and sends nothing anywhere.

It also has a second mode for guardrails. Give it a policy whose Deny statements describe what must never be possible and it tells you whether the policy under review allows any of it.

## Why I built it

AWS has a service that answers this kind of question, IAM Access Analyzer custom policy checks. It needs an account, credentials in CI and a call per check. I wanted something that runs on a laptop, in a pre commit hook or in a build with no cloud access and that shows its working.

I also wanted something stronger than a rule list. A rule list tells you a policy looks risky. A proof tells you that access grew and gives you the action, the resource and the context that show it. Nobody argues with a concrete request.

Racket suits the job. A policy becomes a small formula, wildcard patterns become little automata and the whole solver is one file that uses only what ships with Racket.

## When to use it

- On every pull request that touches an IAM policy, bucket policy, KMS key policy, trust policy or SCP.
- When refactoring one large policy into several, to prove that the split changed nothing.
- When an AI coding agent edits infrastructure code. Agents are quick to fix an access denied error by widening a policy and this catches it.
- When shrinking a role to least privilege, to confirm that the change only removes access.
- When a security team wants a short list of things no team policy may ever grant.

It is not a policy generator and it does not look at your account. It judges the documents you give it.

## How it works

**Reading.** `read-strict-json` is a small JSON reader that rejects duplicate keys. The usual reader keeps the last duplicate, which in a `Condition` block means a restriction vanishes without a word. `parse-policy` then checks every element name and operator. A misspelled `Conditions` is an error, never ignored. It also opens the envelopes that `aws iam get-policy-version`, `get-role-policy` and `s3api get-bucket-policy` print, including the URL encoded form.

**Atoms.** `statement-atoms` turns each statement into constraints on single keys: the action, the resource, the principal and each condition key. A key holds a set of values and an absent key is the empty set. Four quantifiers cover all of IAM's behaviour: `any`, `all`, `opt-any` and `ne-all`. `negate` maps each one onto another, so missing keys, `IfExists`, negated operators, `ForAllValues` and `ForAnyValue` need no special cases in the solver.

**Emptiness.** `find-string` decides whether a string exists that matches some patterns and avoids others. It runs all the patterns side by side as one automaton and searches breadth first, so the first hit is also the shortest. It only tries characters that a live pattern position names, plus one spare that stands for every other character. Numbers, dates and IP ranges go through `find-point`, which tests the values around each bound. Truth can only change there, so the check is complete.

**Search.** `solve` is a small backtracking solver. "Not covered by any old Allow" becomes one clause per old statement. It picks the shortest open clause first and drops clauses that are already satisfied. `solve-choices` handles the other route to new access, where an old Deny used to block the request. That is why a finding can tell you which Deny you weakened.

**Policy variables.** `${aws:username}` ties a resource to a context value. `assignments` fixes each variable to a set of telling values, including absent. Each one is then solved exactly. The values come from `variable-candidates`: a fresh name, every literal the policies compare that key with and whatever other patterns put in the same position. If one statement says `home/${aws:username}/*` and another names `home/alice/*`, then `alice` is tried.

**Caller identity.** A witness that is anonymous and also carries an organisation id is nonsense. `derived-identity` works out `aws:PrincipalArn`, `aws:PrincipalAccount`, `aws:username` and related keys from the principal and the solver runs again with those pinned. If no consistent caller turns up the finding stays and carries a caution line.

**Replay.** Every witness goes through `decide`, a separate evaluator that applies IAM's rules to one concrete request. It has its own pattern matcher and shares none of the search code. If the evaluator disagrees with the solver, the result is reported as undecided.

Once widening is proven, each entry of `HIGH-RISK-ACTIONS` is checked in turn, so the report lists newly gained actions such as `iam:PassRole`, `kms:PutKeyPolicy` or `cloudtrail:StopLogging`.

## Usage

You need Racket 8. There are no packages to install beyond the standard distribution.

```
racket IAMAccessWideningProver.rkt --old before.json --new after.json
```

Against the main branch in CI:

```
git show origin/main:iam/deploy.json > /tmp/before.json
racket IAMAccessWideningProver.rkt --old /tmp/before.json --new iam/deploy.json
```

Output for the MFA example:

```
WIDENED
  after.json statement[1]
    because    before.json statement[0] "Mfa" used to deny it
    action     iam:GetRole
    resource   arn:aws:iam:::example
    absent     aws:multifactorauthpresent
    replay     old explicit-deny, new allow
    high risk  iam:PassRole: hand a more privileged role to a service
    high risk  iam:CreatePolicyVersion: rewrite a managed policy
    ...
```

Checking guardrails, with or without an old version:

```
racket IAMAccessWideningProver.rkt --forbid never.json --new after.json
```

| Flag | Meaning |
|---|---|
| `--old` | Policy before the change. Repeat it to combine several policies attached to one identity. `none` means there was no policy. |
| `--new` | Policy after the change. Repeatable. `-` reads stdin. |
| `--boundary` | SCP or permissions boundary that must also allow the request. Repeatable, applied to both sides. |
| `--forbid` | Policy whose Deny statements describe requests that must never be allowed. |
| `--actions` | File of real action names, one per line. Limits the search to actions that exist. |
| `--assume-present` | Condition key that every request carries, for example a tag your platform enforces. |
| `--fail-on` | `any` (default), `high-risk` or `never`. |
| `--max-nodes` | Search budget per statement, default 200000. |
| `--json` | One JSON object with every finding and its request. |

Exit codes: 0 when nothing at the chosen level was found, 1 when access widened or something forbidden is allowed, 2 for bad input or usage and 3 when the tool could not decide. Treat 3 as a failure. With `--fail-on never` the code is 0 once the policies have been read.

Verdicts are `EQUIVALENT`, `NARROWED`, `WIDENED`, `UNDECIDED`, `FORBIDDEN ACCESS` and `NOTHING FORBIDDEN IS ALLOWED`. A change that adds and removes access is `WIDENED` and lists what went away underneath.

From Racket, call `prove-diff` or `prove-forbidden` on the results of `load-policy`, then `render-text`, `report->jsexpr` or `exit-code-for`. `decide` is exported too and is handy as a plain offline IAM evaluator.

Run the tests with `raco test IAMAccessWideningProver.rkt`. Besides the targeted cases, they compare the solver with brute force on 150 random policy pairs. While building it I ran a larger version of the same comparison over thousands of pairs. Without policy variables the solver never missed a widening that brute force found.

## Notes

- **Policy variables are sampled.** With no `${...}` in either file, a clean verdict covers every request in the model. With variables it covers the values that were tried and the report says how many combinations that was. In testing, before I added very short values to the list, one odd case slipped through. Treat a clean result with variables as strong evidence, not as a proof.
- **Actions are not checked against a service catalogue.** Without `--actions`, moving from a full list of today's `s3:Get` actions to `s3:Get*` counts as widening. I think that is right, because AWS adds actions, but the flag is there if you disagree. The tool also does not know which resource types an action accepts.
- **Wildcards cross colons in `Resource`.** The IAM guide says a `*` at the end of an ARN segment can match past the colon and S3 documentation is stricter. I use the wider reading for every `*` in `Resource` on both sides. The Arn condition operators match segment by segment.
- **Two keys are assumed present in every request:** `aws:SecureTransport` and `aws:CurrentTime`. `aws:EpochTime` is treated as the same key as `aws:CurrentTime`. The list is the constant `ALWAYS-PRESENT`, so change it if your services behave differently.
- **Other related keys are independent.** `aws:SourceArn` and `aws:SourceAccount` can disagree in a witness, as can `aws:ResourceAccount` and the resource ARN. That can produce a request that would never occur. It cannot hide one that would.
- **A condition key counts as multivalued** only when every comparison on it uses `ForAllValues` or `ForAnyValue`. If a plain operator touches the same key anywhere, it holds at most one value.
- **Account principals cover the whole account** and role principals cover their sessions. `NotPrincipal` is matched literally and the report says so. It is a trap in real policies too.
- **One policy type per run.** An identity policy and a bucket policy cannot be compared with each other. The final decision AWS makes also depends on policies you did not pass in, on session policies and on cross account rules.
- **Old language version.** A policy without `"Version": "2012-10-17"` treats `${aws:username}` as plain text. The tool does the same and points it out.
- **Render templates first.** A Terraform or CloudFormation expression inside a policy is rejected with a message, since guessing its value would make the answer worthless.
- **Speed.** Small policies finish in well under a second. A pair of 60 statement files with 20 ARNs in each statement, about 78 KB per file and far beyond the size AWS accepts, took about six seconds.
