# Postgres Row Security Gap Auditor

Row level security in Postgres fails open in about a dozen quiet ways. None of them raises an error, the query just returns every tenant's rows. This is a read only SQL audit that reads `pg_catalog`, works out which roles really get filtered on which tables and lists every gap with the statement that closes it.

**Language:** SQL | **Lines:** 1311 | **Added:** 2026-12-18

## What this solves

Multi tenant apps on Postgres, Supabase and PostgREST put their whole isolation model into `CREATE POLICY`. The policies usually look right in review. The leak comes from somewhere next to the policy, in a rule of the server that is easy to forget:

- The table owner skips every policy unless the table is `FORCE ROW LEVEL SECURITY`. If the app connects as the role that ran the migrations, RLS is decoration.
- A view reads its base tables as the view owner. A plain `CREATE VIEW` over a protected table hands every reader the owner's row set. Only `security_invoker = true` on Postgres 15 and newer changes that.
- `BYPASSRLS` is not inherited through role membership, but `SET ROLE` picks it up. A login role that is a member of a bypass role is one statement from seeing everything.
- Policies written with `CREATE POLICY` on a table where nobody ran `ENABLE ROW LEVEL SECURITY` are stored and ignored.
- An `UPDATE` policy with a real `USING` and `WITH CHECK (true)` lets a caller rewrite `tenant_id` and push its row into another tenant.
- Policies on a partitioned table do not apply to a query that names the partition directly. Same for old style inheritance children.
- `TRUNCATE` ignores policies completely.
- A `SECURITY DEFINER` function runs as its owner, so a function owned by the table owner reads every row for whoever may execute it. `EXECUTE` is granted to `PUBLIC` by default.
- A materialized view is a snapshot taken as its owner and cannot have policies at all.
- A `RESTRICTIVE` policy with no `PERMISSIVE` one beside it grants nothing, so the table looks empty and someone "fixes" it with `USING (true)`.
- A policy that reads `user_metadata` from the JWT trusts a claim the end user can edit.

Each of these is a catalog fact. You can find all of them without reading one row of data, which is what this script does. It also reports the operational problems that make teams switch RLS off again: policy columns with no index on a large table, session functions evaluated once per row, `current_setting` calls that throw when the parameter is unset and policies that recurse into themselves.

## Why I built it

I kept seeing the same review: someone opens the migration, reads the policy text, confirms `tenant_id = auth.uid()` is there and approves. That checks the one part that is rarely wrong. Whether the policy is ever evaluated depends on who owns the table, which role the pool logs in as, what that role is a member of, how the views were created and what the grants look like, and that information is spread over `pg_class`, `pg_policy`, `pg_roles`, `pg_auth_members`, `pg_rewrite`, `pg_depend` and `pg_proc`.

Supabase ships a linter for some of this, but it is tied to their role names and their dashboard. I wanted the same idea for any Postgres: RDS, Cloud SQL, a plain server with a custom `app.tenant_id` setting. I also wanted it to answer the direct question "for role X on table Y, what happens on SELECT", because that table is what you actually show an auditor. And I wanted every finding to come with the `ALTER` or `REVOKE` that fixes it, so the output is a to do list and not a report.

The other thing I cared about was noise. A checker that flags every `USING (true)` is useless on a codebase that uses the standard pattern of a true permissive policy narrowed by a restrictive tenant policy. So the checks mirror what the server does: the same membership test the executor uses, restrictive policies taken into account and trusted roles configurable.

## When to use it

- Before a security review or SOC 2 evidence request where you have to show tenant isolation holds for every table, not just the ones someone remembered.
- After adopting RLS on an existing schema, to find the tables, partitions and views that were missed.
- In CI against a database built from migrations, so a new table without policies or a new view without `security_invoker` fails the build.
- On a Supabase or PostgREST project, to check what `anon` and `authenticated` can reach.
- When RLS queries got slow and you want to know which policies cause sequential scans or per row function calls.
- When a query fails with "infinite recursion detected in policy" and you need to see which policies read each other.

## How it works

The script creates the schema `row_security_audit`, four small configuration tables, nine functions and ten views. Nothing is stored from your data. The views are dropped and recreated on every run. The configuration tables are kept.

**Configuration.** `trusted_roles` lists roles that are expected to see every row, seeded with the administrative roles of RDS, Cloud SQL, AlloyDB, Azure and Supabase. Superusers and `pg_` predefined roles are always trusted. `api_roles` lists roles an HTTP layer hands to end users, seeded with `anon`, `authenticated`, `web_anon` and `web_user`. `ignored_schemas` removes schemas from the audit. `settings` holds `large_table_rows` (default 10000), the estimated size from which performance findings become MEDIUM, and `subject_sample`, the number of role names printed before a finding switches to a count.

**Roles.** The view `role_facts` computes for each role whether it is trusted, whether it is an API role and whether it is reachable, meaning it can log in or some non superuser login role can switch into it. `can_assume(member, target)` does that test and handles the Postgres 16 split of membership into INHERIT and SET options. The view `subjects` is the set of untrusted, reachable roles. Those are the callers every check is evaluated for. A group role that nobody is a member of cannot run a statement, so it never shows up as a risk.

**The core rule.** `bypass_reason(role, table)` mirrors `check_enable_rls` in the server. It returns `superuser`, `BYPASSRLS attribute`, a text about owner privileges on a table that is not forced, or NULL when policies apply. `policy_applies(polroles, role)` uses `pg_has_role(..., 'USAGE')`, which is the same `has_privs_of_role` test the server uses to decide whether a policy's `TO` list covers the current role. `can_run(role, relation, command)` checks table level and column level privileges.

**Tables and policies.** `audited_tables` lists ordinary and partitioned tables outside system schemas and extensions, with owner, enabled and forced flags, policy count and an estimated row count that sums leaf partitions. `policies` decodes `pg_policy`, including `effective_check`, which is `WITH CHECK` when present and the `USING` expression otherwise, because that is what the server applies to new rows. `policy_columns` gets the columns a policy reads from the dependency rows Postgres records in `pg_depend` when the policy is created. That gives exact column references without parsing expressions.

**Access matrix.** `access_matrix` has one row per protected table, subject and command the subject holds a privilege for. `access_mode` is `BYPASS`, `DENIED` (privilege held, no permissive policy applies), `UNRESTRICTED` (a permissive policy that is literally `true` applies and no restrictive policy narrows it) or `FILTERED`. This is the view to export for an access review.

**Views.** `view_exposure` walks `pg_rewrite` and `pg_depend` with a recursive query from every view and materialized view down to protected tables. It carries the checking role through nested views: `is_security_invoker` reads `reloptions`, a security invoker view passes on whoever is checking above it and any other view replaces that with its own owner. A row comes out only when a protected table ends up being read as someone other than the caller.

**Functions.** `definer_functions` lists `SECURITY DEFINER` functions outside extensions, whether `search_path` is pinned in `proconfig`, which subjects can execute them and which protected tables the owner bypasses and the body refers to. The table link comes from `pg_depend` for `BEGIN ATOMIC` bodies and from a whole word match on `prosrc` otherwise, with names escaped by `regex_quote`.

**Findings.** The view `findings` is a union of checks over those building blocks, each block materialized once. There are 28 check ids. Columns are `severity`, `check_id`, `schema_name`, `object_name`, `subject`, `detail`, `remediation` and `severity_rank`.

HIGH: `POLICIES_NOT_ENFORCED`, `RLS_DISABLED_EXPOSED`, `OWNER_BYPASS`, `BYPASSRLS_LOGIN_ROLE`, `BYPASS_ROLE_ASSUMABLE`, `POLICY_UNRESTRICTED` on write commands, `POLICY_CHECK_WIDER_THAN_USING`, `POLICY_TRUSTS_USER_METADATA`, `TRUNCATE_IGNORES_POLICIES`, `CHILD_TABLE_DIRECT_ACCESS`, `VIEW_BYPASSES_POLICIES`, `MATVIEW_SNAPSHOT_UNFILTERED` and `DEFINER_FUNCTION_BYPASSES_POLICIES`.

MEDIUM: `RLS_DISABLED_TENANT_COLUMN` (an unprotected table that has a column other tables' policies filter on), `VIEW_CHECKED_AS_OWNER`, `DEFINER_FUNCTION_MUTABLE_SEARCH_PATH`, `RESTRICTIVE_WITHOUT_PERMISSIVE`, `POLICY_SELF_REFERENCE`, `POLICY_MUTUAL_REFERENCE` and `POLICY_COLUMN_UNINDEXED`.

LOW: `POLICY_READS_PROTECTED_TABLE`, `POLICY_PER_ROW_FUNCTION`, `POLICY_SETTING_NOT_OPTIONAL`, `RLS_ENABLED_NO_POLICY`, `GRANT_WITHOUT_POLICY`, `POLICY_WITHOUT_GRANT`, `UNIQUE_INDEX_CROSS_TENANT` and `POLICY_COLUMN_NULLABLE`.

`summary` counts findings per severity and check. `finding_count(min_severity)` returns one number for a pipeline gate. An unknown severity string counts everything, so a typo fails closed.

## Usage

Run the file with psql against the database you want audited, as any role that may create a schema there. It prints the summary at the end.

```
psql -h your-host -U your-admin-user -d your-database -f PostgresRowSecurityGapAuditor.sql
```

Read the findings, worst first:

```sql
SELECT severity, check_id, schema_name, object_name, subject, detail, remediation
FROM row_security_audit.findings
ORDER BY severity_rank, check_id, schema_name, object_name;
```

See what one role can do on every protected table:

```sql
SELECT schema_name, table_name, command, access_mode, bypass_reason,
       permissive_policies, restrictive_policies
FROM row_security_audit.access_matrix
WHERE role_name = 'app_user'
ORDER BY schema_name, table_name, command;
```

Tell the audit about your own setup, then query again. No rerun of the file is needed, the views read these tables live:

```sql
INSERT INTO row_security_audit.trusted_roles (role_name, reason)
VALUES ('migrator', 'Owns the schema, used only by the deploy job');

INSERT INTO row_security_audit.api_roles (role_name) VALUES ('portal_user');

INSERT INTO row_security_audit.ignored_schemas (schema_name) VALUES ('audit_archive');

UPDATE row_security_audit.settings SET value = '100000' WHERE key = 'large_table_rows';
```

Gate a pipeline on HIGH findings. Pass `'MEDIUM'` to include those too:

```
psql -h your-host -U your-admin-user -d your-database -tAc \
  "SELECT row_security_audit.finding_count('HIGH')" | grep -qx 0
```

Look at the supporting views when a finding needs more context:

```sql
SELECT * FROM row_security_audit.view_exposure;
SELECT signature, owner_name, search_path_pinned, callers, bypassed_tables
FROM row_security_audit.definer_functions;
SELECT * FROM row_security_audit.summary;
```

Remove everything with `DROP SCHEMA row_security_audit CASCADE;`.

## Notes

- It needs PostgreSQL 12 or newer. I tested it on PostgreSQL 16, including a run as a non superuser role and a database with 600 protected tables, 1800 policies and about 50 roles, where the full findings query took around seven seconds. The `security_invoker` logic degrades correctly on 12 to 14 because those versions never carry the option.
- It audits one database. Policies, tables and views are per database, roles are cluster wide. Run it in each database you care about.
- It only reads catalogs. It writes its own schema and nothing else, so it is safe on a primary. It cannot run on a read replica because it has to create views. Install it on the primary and query the views from the replica.
- `OWNER_BYPASS` is HIGH on purpose. If the owning role is used only for migrations, add it to `trusted_roles`. If the application logs in as the owner, use `FORCE ROW LEVEL SECURITY` or a separate application role. On Supabase, `postgres` and `service_role` are seeded as trusted, so server side code that uses those connections is assumed to be meant to bypass.
- Text based checks are heuristics and say so in their names: `POLICY_SELF_REFERENCE`, `POLICY_PER_ROW_FUNCTION`, `POLICY_SETTING_NOT_OPTIONAL`, `POLICY_TRUSTS_USER_METADATA` and the function body match in `DEFINER_FUNCTION_BYPASSES_POLICIES` look at the expression or source text Postgres prints back. A function that builds table names with dynamic SQL will not be linked to its tables. The mutable search path finding still catches it.
- `POLICY_UNRESTRICTED` only matches a condition that is literally `true`. A tautology like `1 = 1` or a function that always returns true is not detected.
- Recursion findings follow the server's rule that a subquery inside a policy is filtered by the SELECT policies of the table it reads. Only SELECT and ALL policies can form a cycle, so a DELETE policy that looks up its own table is not flagged as recursive.
- Things the catalog cannot show are out of scope: a pooler in transaction mode leaking a session level `SET app.tenant_id` between clients, callers who can run arbitrary SQL and set the custom parameter themselves, logical replication publishing rows regardless of policies and column values leaking through error messages of functions that are not leakproof.
- Row counts come from `pg_class.reltuples`. On a table that was never analyzed the estimate is zero and the performance findings stay at LOW or do not appear. Run `ANALYZE` first if that matters.
- Large catalogs: every check runs for every untrusted reachable role. If you have thousands of roles, put the service roles you do not care about into `trusted_roles` to cut the work.
