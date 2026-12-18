-- PostgresRowSecurityGapAuditor.sql
--
-- Read only catalog audit for PostgreSQL row level security. It installs
-- views and helper functions in its own schema, reads pg_catalog and never
-- touches table data. Safe to run against a production primary.
--
-- Requires PostgreSQL 12 or newer. Run it with psql as a role that may
-- create a schema in the target database.

\set ON_ERROR_STOP on

BEGIN;

-- Keeps a second run quiet: the IF EXISTS and IF NOT EXISTS statements
-- below would otherwise print a notice each.
SET LOCAL client_min_messages = warning;

CREATE SCHEMA IF NOT EXISTS row_security_audit;

COMMENT ON SCHEMA row_security_audit IS
  'Read only row level security gap audit. Remove with DROP SCHEMA row_security_audit CASCADE.';

-- Views are rebuilt on every run so an upgrade of this file never trips over
-- a changed column list. The three configuration tables below survive.
DROP VIEW IF EXISTS row_security_audit.summary CASCADE;
DROP VIEW IF EXISTS row_security_audit.findings CASCADE;
DROP VIEW IF EXISTS row_security_audit.definer_functions CASCADE;
DROP VIEW IF EXISTS row_security_audit.view_exposure CASCADE;
DROP VIEW IF EXISTS row_security_audit.access_matrix CASCADE;
DROP VIEW IF EXISTS row_security_audit.policy_columns CASCADE;
DROP VIEW IF EXISTS row_security_audit.policies CASCADE;
DROP VIEW IF EXISTS row_security_audit.audited_tables CASCADE;
DROP VIEW IF EXISTS row_security_audit.subjects CASCADE;
DROP VIEW IF EXISTS row_security_audit.role_facts CASCADE;

-- ---------------------------------------------------------------------
-- 1. Configuration
-- ---------------------------------------------------------------------

-- Roles that are expected to see every row. A superuser is always trusted
-- and does not need a row here. Everything else that turns out to bypass
-- row security is reported, so list your migration role here if it owns
-- the tables and is never used by application traffic.
CREATE TABLE IF NOT EXISTS row_security_audit.trusted_roles (
  role_name text PRIMARY KEY,
  reason    text NOT NULL
);

INSERT INTO row_security_audit.trusted_roles (role_name, reason) VALUES
  ('rds_superuser',              'AWS RDS and Aurora administrative role'),
  ('rdsadmin',                   'AWS RDS internal service role'),
  ('cloudsqlsuperuser',          'Google Cloud SQL administrative role'),
  ('cloudsqladmin',              'Google Cloud SQL internal service role'),
  ('alloydbsuperuser',           'Google AlloyDB administrative role'),
  ('azure_pg_admin',             'Azure Database for PostgreSQL administrative role'),
  ('azuresu',                    'Azure Database for PostgreSQL internal service role'),
  ('supabase_admin',             'Supabase platform administrative role'),
  ('supabase_auth_admin',        'Supabase auth service role'),
  ('supabase_storage_admin',     'Supabase storage service role'),
  ('supabase_replication_admin', 'Supabase replication role'),
  ('supabase_read_only_user',    'Supabase platform read only role'),
  ('service_role',               'Supabase server side key role, bypasses row security by design'),
  ('authenticator',              'PostgREST connection role, switches into request roles by design'),
  ('dashboard_user',             'Supabase dashboard role'),
  ('postgres',                   'Default administrative role')
ON CONFLICT (role_name) DO NOTHING;

-- Roles that an HTTP layer hands to unauthenticated or end user traffic.
-- A table without row security that one of these can touch is the whole
-- table on the network.
CREATE TABLE IF NOT EXISTS row_security_audit.api_roles (
  role_name text PRIMARY KEY
);

INSERT INTO row_security_audit.api_roles (role_name) VALUES
  ('anon'), ('authenticated'), ('web_anon'), ('web_user')
ON CONFLICT (role_name) DO NOTHING;

-- Schemas the audit skips. pg_catalog, information_schema, toast and temp
-- schemas are always skipped and do not need a row.
CREATE TABLE IF NOT EXISTS row_security_audit.ignored_schemas (
  schema_name text PRIMARY KEY
);

INSERT INTO row_security_audit.ignored_schemas (schema_name) VALUES
  ('row_security_audit')
ON CONFLICT (schema_name) DO NOTHING;

CREATE TABLE IF NOT EXISTS row_security_audit.settings (
  key   text PRIMARY KEY,
  value text NOT NULL,
  note  text NOT NULL
);

INSERT INTO row_security_audit.settings (key, value, note) VALUES
  ('large_table_rows', '10000',
   'Estimated row count from which policy performance findings are raised to MEDIUM'),
  ('subject_sample', '6',
   'How many role names a finding lists before it prints a count instead')
ON CONFLICT (key) DO NOTHING;

-- ---------------------------------------------------------------------
-- 2. Helpers
-- ---------------------------------------------------------------------

CREATE OR REPLACE FUNCTION row_security_audit.setting_int(p_key text, p_default bigint)
RETURNS bigint
LANGUAGE sql STABLE
AS $fn$
  SELECT coalesce(
    (SELECT CASE WHEN s.value ~ '^[0-9]{1,15}$' THEN s.value::bigint END
     FROM row_security_audit.settings s
     WHERE s.key = p_key),
    p_default);
$fn$;

-- Can p_member end up running statements as p_target. PostgreSQL 16 split
-- membership into INHERIT and SET options, so a membership row no longer
-- implies SET ROLE. Before 16 every membership allowed it.
CREATE OR REPLACE FUNCTION row_security_audit.can_assume(p_member oid, p_target oid)
RETURNS boolean
LANGUAGE plpgsql STABLE
AS $fn$
BEGIN
  IF p_member = p_target THEN
    RETURN true;
  END IF;
  IF current_setting('server_version_num')::int >= 160000 THEN
    RETURN pg_catalog.pg_has_role(p_member, p_target, 'USAGE')
        OR pg_catalog.pg_has_role(p_member, p_target, 'SET');
  END IF;
  RETURN pg_catalog.pg_has_role(p_member, p_target, 'MEMBER');
END;
$fn$;

-- Why a role skips row security on a table, or NULL when policies apply.
-- This mirrors check_enable_rls in the server: superuser, the BYPASSRLS
-- attribute on the role itself (attributes are never inherited) or holding
-- the privileges of the owner while the table is not forced.
CREATE OR REPLACE FUNCTION row_security_audit.bypass_reason(p_role oid, p_table oid)
RETURNS text
LANGUAGE sql STABLE
AS $fn$
  SELECT CASE
    WHEN r.rolsuper THEN 'superuser'
    WHEN r.rolbypassrls THEN 'BYPASSRLS attribute'
    WHEN NOT c.relforcerowsecurity
         AND pg_catalog.pg_has_role(r.oid, c.relowner, 'USAGE')
      THEN CASE WHEN r.oid = c.relowner
                THEN 'table owner and the table is not forced'
                ELSE 'inherits table owner '
                     || pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(c.relowner))
                     || ' and the table is not forced'
           END
  END
  FROM pg_catalog.pg_roles r, pg_catalog.pg_class c
  WHERE r.oid = p_role AND c.oid = p_table;
$fn$;

-- Does a policy with this role list apply to p_role. Element 0 is PUBLIC.
-- The server uses has_privs_of_role, which is the USAGE test here.
CREATE OR REPLACE FUNCTION row_security_audit.policy_applies(p_polroles oid[], p_role oid)
RETURNS boolean
LANGUAGE sql STABLE
AS $fn$
  SELECT EXISTS (
    SELECT 1
    FROM unnest(p_polroles) AS pr(role_oid)
    WHERE pr.role_oid = 0
       OR pg_catalog.pg_has_role(p_role, pr.role_oid, 'USAGE'));
$fn$;

-- Table level or column level privilege for one command. DELETE and
-- TRUNCATE have no column form.
CREATE OR REPLACE FUNCTION row_security_audit.can_run(p_role oid, p_rel oid, p_command text)
RETURNS boolean
LANGUAGE sql STABLE
AS $fn$
  SELECT CASE
    WHEN p_command IN ('SELECT', 'INSERT', 'UPDATE')
      THEN pg_catalog.has_any_column_privilege(p_role, p_rel, p_command)
    ELSE pg_catalog.has_table_privilege(p_role, p_rel, p_command)
  END;
$fn$;

-- Does a view run with the privileges of whoever calls it (PostgreSQL 15
-- security_invoker). Older servers never carry the option, so every view
-- there runs as its owner.
CREATE OR REPLACE FUNCTION row_security_audit.is_security_invoker(p_reloptions text[])
RETURNS boolean
LANGUAGE sql IMMUTABLE
AS $fn$
  SELECT EXISTS (
    SELECT 1
    FROM unnest(coalesce(p_reloptions, ARRAY[]::text[])) AS o(opt)
    WHERE lower(split_part(o.opt, '=', 1)) = 'security_invoker'
      AND lower(split_part(o.opt, '=', 2)) IN ('true', 'on', 'yes', '1', 't', 'y'));
$fn$;

-- Short readable list of names with an overflow count.
CREATE OR REPLACE FUNCTION row_security_audit.name_list(p_names text[])
RETURNS text
LANGUAGE sql STABLE
AS $fn$
  WITH lim AS (
    SELECT greatest(row_security_audit.setting_int('subject_sample', 6), 1) AS n
  ), ordered AS (
    SELECT DISTINCT x.name
    FROM unnest(p_names) AS x(name)
    WHERE x.name IS NOT NULL
  ), ranked AS (
    SELECT name, row_number() OVER (ORDER BY name) AS rn, count(*) OVER () AS total
    FROM ordered
  )
  SELECT string_agg(r.name, ', ' ORDER BY r.rn)
         || CASE WHEN max(r.total) > max(lim.n)
                 THEN ' and ' || (max(r.total) - max(lim.n)) || ' more'
                 ELSE '' END
  FROM ranked r, lim
  WHERE r.rn <= lim.n;
$fn$;

-- Escape a catalog name for use inside a regular expression.
CREATE OR REPLACE FUNCTION row_security_audit.regex_quote(p_text text)
RETURNS text
LANGUAGE sql IMMUTABLE
AS $fn$
  SELECT regexp_replace(p_text, '([^a-zA-Z0-9_])', '\\\1', 'g');
$fn$;

-- ---------------------------------------------------------------------
-- 3. Roles
-- ---------------------------------------------------------------------

-- One row per role with the facts every check needs. A role is reachable
-- when it can open a session or when some login role can switch into it.
-- A group role nobody is a member of cannot run a statement, so it is not
-- reported as an attacker. Superusers are left out of that test because the
-- server treats them as members of every role.
CREATE VIEW row_security_audit.role_facts AS
SELECT r.oid AS role_oid,
       r.rolname AS role_name,
       r.rolcanlogin AS can_login,
       r.rolsuper AS is_superuser,
       r.rolbypassrls AS has_bypassrls,
       (r.rolsuper
        OR r.rolname ~ '^pg_'
        OR EXISTS (SELECT 1 FROM row_security_audit.trusted_roles t
                   WHERE t.role_name = r.rolname)) AS is_trusted,
       EXISTS (SELECT 1 FROM row_security_audit.api_roles a
               WHERE a.role_name = r.rolname) AS is_api_role,
       (r.rolcanlogin
        OR EXISTS (SELECT 1 FROM pg_catalog.pg_roles l
                   WHERE l.rolcanlogin
                     AND NOT l.rolsuper
                     AND l.oid <> r.oid
                     AND row_security_audit.can_assume(l.oid, r.oid))) AS is_reachable
FROM pg_catalog.pg_roles r;

-- The roles the audit treats as callers whose access must be filtered.
CREATE VIEW row_security_audit.subjects AS
SELECT role_oid, role_name, can_login, has_bypassrls, is_api_role
FROM row_security_audit.role_facts
WHERE NOT is_trusted
  AND is_reachable;

-- ---------------------------------------------------------------------
-- 4. Tables and policies
-- ---------------------------------------------------------------------

CREATE VIEW row_security_audit.audited_tables AS
SELECT c.oid AS table_oid,
       n.nspname AS schema_name,
       c.relname AS table_name,
       c.relkind AS relkind,
       c.relowner AS owner_oid,
       pg_catalog.pg_get_userbyid(c.relowner) AS owner_name,
       c.relrowsecurity AS rls_enabled,
       c.relforcerowsecurity AS rls_forced,
       c.relispartition AS is_partition,
       (SELECT count(*) FROM pg_catalog.pg_policy p WHERE p.polrelid = c.oid) AS policy_count,
       CASE
         WHEN c.relkind = 'p' THEN coalesce((
           SELECT sum(greatest(leaf.reltuples, 0))::bigint
           FROM pg_catalog.pg_partition_tree(c.oid) pt
           JOIN pg_catalog.pg_class leaf ON leaf.oid = pt.relid
           WHERE pt.isleaf), 0)
         ELSE greatest(c.reltuples, 0)::bigint
       END AS estimated_rows,
       format('%I.%I', n.nspname, c.relname) AS qualified_name
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p')
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND n.nspname !~ '^pg_(toast|temp)'
  AND NOT EXISTS (SELECT 1 FROM row_security_audit.ignored_schemas i
                  WHERE i.schema_name = n.nspname)
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
                  WHERE d.classid = 'pg_catalog.pg_class'::regclass
                    AND d.objid = c.oid
                    AND d.deptype = 'e');

-- effective_check is what the server applies to a new row: WITH CHECK when
-- present, otherwise the USING expression. SELECT and DELETE policies have
-- no check at all.
CREATE VIEW row_security_audit.policies AS
SELECT p.oid AS policy_oid,
       t.table_oid,
       t.schema_name,
       t.table_name,
       t.qualified_name,
       p.polname AS policy_name,
       CASE p.polcmd WHEN 'r' THEN 'SELECT' WHEN 'a' THEN 'INSERT'
                     WHEN 'w' THEN 'UPDATE' WHEN 'd' THEN 'DELETE'
                     ELSE 'ALL' END AS command,
       p.polpermissive AS is_permissive,
       p.polroles AS role_oids,
       ARRAY(SELECT CASE WHEN pr.role_oid = 0 THEN 'public'
                         ELSE pg_catalog.pg_get_userbyid(pr.role_oid) END
             FROM unnest(p.polroles) AS pr(role_oid)
             ORDER BY 1) AS role_names,
       pg_catalog.pg_get_expr(p.polqual, p.polrelid) AS using_expr,
       pg_catalog.pg_get_expr(p.polwithcheck, p.polrelid) AS check_expr,
       CASE WHEN p.polcmd IN ('r', 'd') THEN NULL
            ELSE coalesce(pg_catalog.pg_get_expr(p.polwithcheck, p.polrelid),
                          pg_catalog.pg_get_expr(p.polqual, p.polrelid))
       END AS effective_check,
       coalesce(pg_catalog.pg_get_expr(p.polqual, p.polrelid), '') || ' '
         || coalesce(pg_catalog.pg_get_expr(p.polwithcheck, p.polrelid), '') AS expr_text,
       -- A policy counts as aimed at untrusted callers when it is granted
       -- to PUBLIC or to at least one role outside trusted_roles.
       EXISTS (SELECT 1
               FROM unnest(p.polroles) AS pr(role_oid)
               LEFT JOIN row_security_audit.role_facts rf ON rf.role_oid = pr.role_oid
               WHERE pr.role_oid = 0 OR NOT coalesce(rf.is_trusted, false)) AS reaches_untrusted
FROM pg_catalog.pg_policy p
JOIN row_security_audit.audited_tables t ON t.table_oid = p.polrelid;

-- Columns a policy expression reads, taken from the dependency rows the
-- server records when the policy is created. No expression parsing.
CREATE VIEW row_security_audit.policy_columns AS
SELECT DISTINCT
       p.policy_oid,
       p.table_oid,
       d.refobjid AS column_table_oid,
       d.refobjsubid::int AS column_number,
       a.attname AS column_name,
       a.atttypid AS column_type,
       a.attnotnull AS is_not_null,
       (d.refobjid = p.table_oid) AS on_policy_table
FROM row_security_audit.policies p
JOIN pg_catalog.pg_depend d
  ON d.classid = 'pg_catalog.pg_policy'::regclass
 AND d.objid = p.policy_oid
 AND d.refclassid = 'pg_catalog.pg_class'::regclass
 AND d.refobjsubid > 0
JOIN pg_catalog.pg_attribute a
  ON a.attrelid = d.refobjid
 AND a.attnum = d.refobjsubid
 AND NOT a.attisdropped;

-- ---------------------------------------------------------------------
-- 5. Effective access per table, role and command
-- ---------------------------------------------------------------------

-- access_mode:
--   BYPASS        policies are not evaluated for this role at all
--   DENIED        the role holds the privilege but no permissive policy
--                 applies, so every row is filtered out or rejected
--   UNRESTRICTED  a permissive policy that is literally true applies and no
--                 restrictive policy narrows it
--   FILTERED      policies apply and at least one of them has a condition
CREATE VIEW row_security_audit.access_matrix AS
WITH subj AS MATERIALIZED (
  SELECT * FROM row_security_audit.subjects
), pols AS MATERIALIZED (
  SELECT * FROM row_security_audit.policies
), base AS (
  SELECT t.table_oid, t.schema_name, t.table_name, t.owner_oid,
         s.role_oid, s.role_name, cmd.command,
         row_security_audit.bypass_reason(s.role_oid, t.table_oid) AS reason
  FROM row_security_audit.audited_tables t
  CROSS JOIN subj s
  CROSS JOIN (VALUES ('SELECT'), ('INSERT'), ('UPDATE'), ('DELETE')) AS cmd(command)
  WHERE t.rls_enabled
    AND row_security_audit.can_run(s.role_oid, t.table_oid, cmd.command)
), applied AS (
  SELECT b.table_oid, b.role_oid, b.command,
         count(p.policy_oid) FILTER (WHERE p.is_permissive) AS permissive_count,
         count(p.policy_oid) FILTER (WHERE NOT p.is_permissive) AS restrictive_count,
         count(p.policy_oid) FILTER (
           WHERE p.is_permissive
             AND CASE b.command
                   WHEN 'INSERT' THEN p.effective_check = 'true'
                   WHEN 'UPDATE' THEN p.using_expr = 'true' AND p.effective_check = 'true'
                   ELSE p.using_expr = 'true'
                 END) AS open_count,
         array_agg(p.policy_name::text ORDER BY p.policy_name)
           FILTER (WHERE p.is_permissive) AS permissive_policies,
         array_agg(p.policy_name::text ORDER BY p.policy_name)
           FILTER (WHERE NOT p.is_permissive) AS restrictive_policies
  FROM base b
  LEFT JOIN pols p
    ON p.table_oid = b.table_oid
   AND p.command IN (b.command, 'ALL')
   AND row_security_audit.policy_applies(p.role_oids, b.role_oid)
  GROUP BY b.table_oid, b.role_oid, b.command
)
SELECT b.schema_name,
       b.table_name,
       b.role_name,
       b.command,
       CASE
         WHEN b.reason IS NOT NULL THEN 'BYPASS'
         WHEN a.permissive_count = 0 THEN 'DENIED'
         WHEN a.open_count > 0 AND a.restrictive_count = 0 THEN 'UNRESTRICTED'
         ELSE 'FILTERED'
       END AS access_mode,
       b.reason AS bypass_reason,
       a.permissive_policies,
       a.restrictive_policies,
       pg_catalog.pg_has_role(b.role_oid, b.owner_oid, 'USAGE') AS holds_owner_privileges,
       b.table_oid,
       b.role_oid
FROM base b
JOIN applied a
  ON a.table_oid = b.table_oid
 AND a.role_oid = b.role_oid
 AND a.command = b.command;

-- ---------------------------------------------------------------------
-- 6. Views and materialized views over protected tables
-- ---------------------------------------------------------------------

-- A view reads its base tables as the view owner unless it is declared
-- security_invoker. The walk carries that checking role down through
-- nested views: a security_invoker view passes on whoever is checking
-- above it, any other view replaces it with its own owner. checker_oid is
-- NULL while the original caller is still the one being checked, which is
-- the safe case. A materialized view is a stored snapshot taken as its
-- owner, so the walk starts from one but never descends into one.
CREATE VIEW row_security_audit.view_exposure AS
WITH RECURSIVE rel_deps AS (
  SELECT DISTINCT rw.ev_class AS view_oid, d.refobjid AS dep_oid
  FROM pg_catalog.pg_rewrite rw
  JOIN pg_catalog.pg_depend d
    ON d.classid = 'pg_catalog.pg_rewrite'::regclass
   AND d.objid = rw.oid
   AND d.refclassid = 'pg_catalog.pg_class'::regclass
   AND d.refobjid <> rw.ev_class
), walk AS (
  SELECT v.oid AS top_oid,
         rd.dep_oid,
         CASE WHEN v.relkind = 'v'
                   AND row_security_audit.is_security_invoker(v.reloptions)
              THEN NULL::oid ELSE v.relowner END AS checker_oid,
         ARRAY[v.oid] AS path,
         1 AS depth
  FROM pg_catalog.pg_class v
  JOIN pg_catalog.pg_namespace n ON n.oid = v.relnamespace
  JOIN rel_deps rd ON rd.view_oid = v.oid
  WHERE v.relkind IN ('v', 'm')
    AND n.nspname NOT IN ('pg_catalog', 'information_schema')
    AND n.nspname !~ '^pg_(toast|temp)'
    AND NOT EXISTS (SELECT 1 FROM row_security_audit.ignored_schemas i
                    WHERE i.schema_name = n.nspname)
    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend e
                    WHERE e.classid = 'pg_catalog.pg_class'::regclass
                      AND e.objid = v.oid
                      AND e.deptype = 'e')
  UNION ALL
  SELECT w.top_oid,
         rd.dep_oid,
         CASE WHEN row_security_audit.is_security_invoker(c.reloptions)
              THEN w.checker_oid ELSE c.relowner END,
         w.path || c.oid,
         w.depth + 1
  FROM walk w
  JOIN pg_catalog.pg_class c ON c.oid = w.dep_oid AND c.relkind = 'v'
  JOIN rel_deps rd ON rd.view_oid = c.oid
  WHERE c.oid <> ALL (w.path)
    AND w.depth < 32
)
SELECT DISTINCT
       vn.nspname AS view_schema,
       v.relname AS view_name,
       v.relkind AS view_kind,
       format('%I.%I', vn.nspname, v.relname) AS view_qualified_name,
       v.oid AS view_oid,
       t.table_oid,
       t.qualified_name AS table_qualified_name,
       w.checker_oid,
       pg_catalog.pg_get_userbyid(w.checker_oid) AS checked_as,
       row_security_audit.bypass_reason(w.checker_oid, t.table_oid) AS bypass_reason,
       w.depth
FROM walk w
JOIN pg_catalog.pg_class v ON v.oid = w.top_oid
JOIN pg_catalog.pg_namespace vn ON vn.oid = v.relnamespace
JOIN row_security_audit.audited_tables t ON t.table_oid = w.dep_oid
WHERE t.rls_enabled
  AND w.checker_oid IS NOT NULL;

-- ---------------------------------------------------------------------
-- 7. SECURITY DEFINER functions
-- ---------------------------------------------------------------------

-- A SECURITY DEFINER function runs as its owner, so row security inside it
-- is decided for the owner and not for the caller. The server records no
-- dependency between a function body and the tables it reads unless the
-- body is written with BEGIN ATOMIC, so the table link is found two ways:
-- recorded dependencies and a whole word match on the function source.
CREATE VIEW row_security_audit.definer_functions AS
WITH subj AS MATERIALIZED (
  SELECT * FROM row_security_audit.subjects
), tabs AS MATERIALIZED (
  SELECT * FROM row_security_audit.audited_tables WHERE rls_enabled
)
SELECT p.oid AS function_oid,
       n.nspname AS schema_name,
       p.proname AS function_name,
       format('%I.%I(%s)', n.nspname, p.proname,
              pg_catalog.pg_get_function_identity_arguments(p.oid)) AS signature,
       pg_catalog.pg_get_userbyid(p.proowner) AS owner_name,
       p.proowner AS owner_oid,
       EXISTS (SELECT 1 FROM unnest(coalesce(p.proconfig, ARRAY[]::text[])) AS c(cfg)
               WHERE c.cfg ~* '^search_path=') AS search_path_pinned,
       EXISTS (SELECT 1
               FROM pg_catalog.aclexplode(
                      coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))) a
               WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE') AS public_execute,
       ARRAY(SELECT s.role_name
             FROM subj s
             WHERE pg_catalog.has_function_privilege(s.role_oid, p.oid, 'EXECUTE')
               AND NOT s.has_bypassrls
               AND NOT pg_catalog.pg_has_role(s.role_oid, p.proowner, 'USAGE')
             ORDER BY s.role_name) AS callers,
       ARRAY(SELECT t.qualified_name
             FROM tabs t
             WHERE row_security_audit.bypass_reason(p.proowner, t.table_oid) IS NOT NULL
               AND (EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
                            WHERE d.classid = 'pg_catalog.pg_proc'::regclass
                              AND d.objid = p.oid
                              AND d.refclassid = 'pg_catalog.pg_class'::regclass
                              AND d.refobjid = t.table_oid)
                    OR p.prosrc ~* ('\m' || row_security_audit.regex_quote(t.table_name) || '\M'))
             ORDER BY t.qualified_name) AS bypassed_tables,
       EXISTS (SELECT 1
               FROM tabs t
               WHERE row_security_audit.bypass_reason(p.proowner, t.table_oid) IS NOT NULL
              ) AS owner_bypasses_any
FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
WHERE p.prosecdef
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND NOT EXISTS (SELECT 1 FROM row_security_audit.ignored_schemas i
                  WHERE i.schema_name = n.nspname)
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend e
                  WHERE e.classid = 'pg_catalog.pg_proc'::regclass
                    AND e.objid = p.oid
                    AND e.deptype = 'e');

-- ---------------------------------------------------------------------
-- 8. Findings
-- ---------------------------------------------------------------------

CREATE VIEW row_security_audit.findings AS
WITH lim AS (
  SELECT row_security_audit.setting_int('large_table_rows', 10000) AS large_rows
),
-- The building block views are computed once each and reused by every
-- check below, which keeps the audit fast on catalogs with many roles.
rolefacts AS MATERIALIZED (SELECT * FROM row_security_audit.role_facts),
subj AS MATERIALIZED (SELECT * FROM row_security_audit.subjects),
tabs AS MATERIALIZED (SELECT * FROM row_security_audit.audited_tables),
pols AS MATERIALIZED (SELECT * FROM row_security_audit.policies),
pcols AS MATERIALIZED (SELECT * FROM row_security_audit.policy_columns),
matrix AS MATERIALIZED (SELECT * FROM row_security_audit.access_matrix),
vexp AS MATERIALIZED (SELECT * FROM row_security_audit.view_exposure),
definers AS MATERIALIZED (SELECT * FROM row_security_audit.definer_functions),
-- Column names that existing policies filter on, used to spot tables that
-- carry the same tenant key but were never protected. A bare "id" is left
-- out because nearly every table has one.
key_names AS (
  SELECT DISTINCT pc.column_name
  FROM pcols pc
  WHERE pc.on_policy_table
    AND pc.column_name <> 'id'
    AND pc.column_type <> 'pg_catalog.bool'::regtype
),
-- Every ancestor of every child table, for partitions and old style
-- inheritance alike.
ancestry AS (
  WITH RECURSIVE up AS (
    SELECT i.inhrelid AS child_oid, i.inhparent AS ancestor_oid, 1 AS depth
    FROM pg_catalog.pg_inherits i
    UNION ALL
    SELECT u.child_oid, i.inhparent, u.depth + 1
    FROM up u
    JOIN pg_catalog.pg_inherits i ON i.inhrelid = u.ancestor_oid
    WHERE u.depth < 32
  )
  SELECT child_oid, ancestor_oid FROM up
),
-- Tables a policy reads through a subquery, other than its own. A subquery
-- inside a policy is itself filtered by the SELECT policies of the table it
-- reads, so only SELECT and ALL policies can form a recursion cycle.
policy_reads AS (
  SELECT DISTINCT pc.policy_oid, pc.table_oid, pc.column_table_oid AS read_table_oid,
         (p.command IN ('SELECT', 'ALL')) AS is_read_policy
  FROM pcols pc
  JOIN pols p ON p.policy_oid = pc.policy_oid
  WHERE NOT pc.on_policy_table
),
raw AS (

  -- Policies were written but row security was never switched on, so the
  -- server ignores every one of them.
  SELECT 'HIGH'::text AS severity,
         'POLICIES_NOT_ENFORCED'::text AS check_id,
         t.schema_name::text AS schema_name,
         t.table_name::text AS object_name,
         NULL::text AS subject,
         format('%s policies exist on %s but row level security is not enabled, so none of them is evaluated.',
                t.policy_count, t.qualified_name) AS detail,
         format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY;', t.qualified_name) AS remediation
  FROM tabs t
  WHERE NOT t.rls_enabled
    AND t.policy_count > 0

  UNION ALL

  -- No row security and an HTTP facing role or PUBLIC holds a privilege.
  SELECT CASE WHEN x.api_names IS NOT NULL THEN 'HIGH' ELSE 'MEDIUM' END,
         'RLS_DISABLED_EXPOSED',
         t.schema_name, t.table_name,
         coalesce(x.api_names, 'public'),
         format('%s has no row level security and %s can reach it, so every row is visible or writable to that caller.',
                t.qualified_name,
                CASE WHEN x.api_names IS NOT NULL
                     THEN 'API role ' || x.api_names
                     ELSE 'PUBLIC, which means every role in the cluster,' END),
         format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY; then add policies, or revoke the grant if the table is not meant to be reachable.',
                t.qualified_name)
  FROM tabs t
  CROSS JOIN LATERAL (
    SELECT (SELECT row_security_audit.name_list(array_agg(s.role_name))
            FROM subj s
            WHERE s.is_api_role
              AND (row_security_audit.can_run(s.role_oid, t.table_oid, 'SELECT')
                   OR row_security_audit.can_run(s.role_oid, t.table_oid, 'INSERT')
                   OR row_security_audit.can_run(s.role_oid, t.table_oid, 'UPDATE')
                   OR row_security_audit.can_run(s.role_oid, t.table_oid, 'DELETE'))) AS api_names,
           EXISTS (SELECT 1
                   FROM pg_catalog.pg_class c,
                        pg_catalog.aclexplode(
                          coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner))) a
                   WHERE c.oid = t.table_oid
                     AND a.grantee = 0
                     AND a.privilege_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE')) AS public_grant
  ) x
  WHERE NOT t.rls_enabled
    AND t.policy_count = 0
    AND NOT t.is_partition
    AND (x.api_names IS NOT NULL OR x.public_grant)

  UNION ALL

  -- No row security, but the table carries a column that policies on
  -- other tables filter on. Usually a table added after the first rollout.
  SELECT 'MEDIUM',
         'RLS_DISABLED_TENANT_COLUMN',
         t.schema_name, t.table_name,
         x.role_names,
         format('%s has no row level security but has column %s, which policies on other tables use as the filter key. Roles holding privileges: %s.',
                t.qualified_name, x.key_columns, x.role_names),
         format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY; then add the same policy shape the sibling tables use.',
                t.qualified_name)
  FROM tabs t
  CROSS JOIN LATERAL (
    SELECT (SELECT string_agg(pg_catalog.quote_ident(a.attname), ', ' ORDER BY a.attnum)
            FROM pg_catalog.pg_attribute a
            JOIN key_names k ON k.column_name = a.attname
            WHERE a.attrelid = t.table_oid AND a.attnum > 0 AND NOT a.attisdropped) AS key_columns,
           (SELECT row_security_audit.name_list(array_agg(s.role_name))
            FROM subj s
            WHERE NOT s.is_api_role
              AND NOT pg_catalog.pg_has_role(s.role_oid, t.owner_oid, 'USAGE')
              AND (row_security_audit.can_run(s.role_oid, t.table_oid, 'SELECT')
                   OR row_security_audit.can_run(s.role_oid, t.table_oid, 'INSERT')
                   OR row_security_audit.can_run(s.role_oid, t.table_oid, 'UPDATE')
                   OR row_security_audit.can_run(s.role_oid, t.table_oid, 'DELETE'))) AS role_names
  ) x
  WHERE NOT t.rls_enabled
    AND t.policy_count = 0
    AND NOT t.is_partition
    AND x.key_columns IS NOT NULL
    AND x.role_names IS NOT NULL

  UNION ALL

  -- Row security is on, not forced, and a role that can open a session
  -- holds the owner's privileges. Policies never run for it.
  SELECT CASE WHEN pg_catalog.pg_has_role(s.role_oid, t.owner_oid, 'USAGE')
              THEN 'HIGH' ELSE 'MEDIUM' END,
         'OWNER_BYPASS',
         t.schema_name, t.table_name,
         s.role_name,
         CASE WHEN pg_catalog.pg_has_role(s.role_oid, t.owner_oid, 'USAGE')
              THEN format('%s %s %s, and the table is not FORCE ROW LEVEL SECURITY, so no policy is evaluated for it.',
                          s.role_name,
                          CASE WHEN s.role_oid = t.owner_oid THEN 'owns'
                               ELSE 'inherits owner ' || t.owner_name || ' of' END,
                          t.qualified_name)
              ELSE format('%s can SET ROLE to owner %s of %s, which is not FORCE ROW LEVEL SECURITY, so one statement switches every policy off.',
                          s.role_name, t.owner_name, t.qualified_name)
         END,
         format('ALTER TABLE %s FORCE ROW LEVEL SECURITY; or connect the application as a role that does not own the table. If %s is a migration role only, add it to row_security_audit.trusted_roles.',
                t.qualified_name, s.role_name)
  FROM tabs t
  JOIN subj s
    ON row_security_audit.can_assume(s.role_oid, t.owner_oid)
  WHERE t.rls_enabled
    AND NOT t.rls_forced
    AND NOT s.has_bypassrls

  UNION ALL

  -- A role outside trusted_roles carries BYPASSRLS and can log in.
  SELECT 'HIGH',
         'BYPASSRLS_LOGIN_ROLE',
         NULL, r.role_name,
         r.role_name,
         format('Login role %s has the BYPASSRLS attribute, so every policy in every database of this cluster is skipped for it.',
                r.role_name),
         format('ALTER ROLE %I NOBYPASSRLS; or add it to row_security_audit.trusted_roles if that is intended.',
                r.role_name)
  FROM rolefacts r
  WHERE r.has_bypassrls
    AND r.can_login
    AND NOT r.is_trusted

  UNION ALL

  -- A login role without the attribute can switch into a role that has it.
  -- BYPASSRLS is not inherited, but SET ROLE picks it up.
  SELECT 'HIGH',
         'BYPASS_ROLE_ASSUMABLE',
         NULL, b.role_name,
         l.role_name,
         format('%s can SET ROLE to %s, which %s. Row security is one statement away from being off for this login.',
                l.role_name, b.role_name,
                CASE WHEN b.is_superuser THEN 'is a superuser' ELSE 'has the BYPASSRLS attribute' END),
         format('REVOKE %I FROM %I; or add %s to row_security_audit.trusted_roles if that is intended.',
                b.role_name, l.role_name, l.role_name)
  FROM rolefacts l
  JOIN rolefacts b
    ON b.role_oid <> l.role_oid
   AND (b.is_superuser OR b.has_bypassrls)
   AND row_security_audit.can_assume(l.role_oid, b.role_oid)
  WHERE l.can_login
    AND NOT l.is_trusted
    AND NOT l.has_bypassrls

  UNION ALL

  -- A permissive policy whose condition is literally true. The usual safe
  -- form of this, a true permissive policy narrowed by a RESTRICTIVE policy
  -- that filters on a real column, is not reported.
  SELECT CASE WHEN p.command = 'SELECT' THEN 'MEDIUM' ELSE 'HIGH' END,
         'POLICY_UNRESTRICTED',
         p.schema_name, p.table_name,
         array_to_string(p.role_names, ', '),
         format('Policy %I on %s for %s applies to %s with %s, so it filters nothing.',
                p.policy_name, p.qualified_name, p.command,
                array_to_string(p.role_names, ', '),
                CASE WHEN p.command = 'INSERT' THEN 'WITH CHECK (true)'
                     WHEN p.command IN ('SELECT', 'DELETE') THEN 'USING (true)'
                     ELSE 'USING (true) and a check that is also true' END),
         format('Replace the condition on policy %I with the real ownership test, or add a RESTRICTIVE policy that carries it.',
                p.policy_name)
  FROM pols p
  JOIN tabs t ON t.table_oid = p.table_oid
  WHERE t.rls_enabled
    AND p.is_permissive
    AND p.reaches_untrusted
    AND CASE p.command
          WHEN 'INSERT' THEN p.effective_check = 'true'
          WHEN 'SELECT' THEN p.using_expr = 'true'
          WHEN 'DELETE' THEN p.using_expr = 'true'
          ELSE p.using_expr = 'true' AND p.effective_check = 'true'
        END
    AND NOT EXISTS (
      SELECT 1 FROM pols r
      WHERE r.table_oid = p.table_oid
        AND NOT r.is_permissive
        AND (r.command = 'ALL' OR p.command = 'ALL' OR r.command = p.command)
        AND coalesce(r.using_expr, r.check_expr) <> 'true'
        AND EXISTS (SELECT 1 FROM pcols rc
                    WHERE rc.policy_oid = r.policy_oid
                      AND rc.on_policy_table
                      AND rc.column_type <> 'pg_catalog.bool'::regtype))

  UNION ALL

  -- The row filter is real but the new row check is true, so a caller can
  -- rewrite the key column and hand its own row to somebody else. Not
  -- reported when a RESTRICTIVE policy checks new rows on the same column.
  SELECT 'HIGH',
         'POLICY_CHECK_WIDER_THAN_USING',
         p.schema_name, p.table_name,
         array_to_string(p.role_names, ', '),
         format('Policy %I on %s for %s filters existing rows with %s but accepts any new row with WITH CHECK (true). A caller can move its rows into another tenant.',
                p.policy_name, p.qualified_name, p.command, p.using_expr),
         format('ALTER POLICY %I ON %s WITH CHECK %s;',
                p.policy_name, p.qualified_name,
                CASE WHEN p.using_expr ~ '^\(.*\)$' THEN p.using_expr
                     ELSE '(' || p.using_expr || ')' END)
  FROM pols p
  JOIN tabs t ON t.table_oid = p.table_oid
  WHERE t.rls_enabled
    AND p.is_permissive
    AND p.reaches_untrusted
    AND p.command IN ('UPDATE', 'ALL')
    AND p.using_expr IS NOT NULL
    AND p.using_expr <> 'true'
    AND p.check_expr = 'true'
    AND NOT EXISTS (
      SELECT 1 FROM pols r
      WHERE r.table_oid = p.table_oid
        AND NOT r.is_permissive
        AND r.command IN ('UPDATE', 'ALL')
        AND r.effective_check <> 'true'
        AND EXISTS (SELECT 1
                    FROM pcols mine
                    JOIN pcols theirs
                      ON theirs.policy_oid = r.policy_oid
                     AND theirs.on_policy_table
                     AND theirs.column_number = mine.column_number
                    WHERE mine.policy_oid = p.policy_oid
                      AND mine.on_policy_table))

  UNION ALL

  -- user_metadata in a JWT is editable by the end user on Supabase style
  -- auth, so a policy that trusts it trusts the caller's own claim.
  SELECT 'HIGH',
         'POLICY_TRUSTS_USER_METADATA',
         p.schema_name, p.table_name,
         array_to_string(p.role_names, ', '),
         format('Policy %I on %s reads user_metadata from the request token. End users can edit that claim themselves, so the policy can be satisfied by anyone.',
                p.policy_name, p.qualified_name),
         'Read the claim from app_metadata, which only server side code can write, or look the value up in a table.'
  FROM pols p
  WHERE p.expr_text ~* 'user_metadata'
    AND p.is_permissive

  UNION ALL

  -- TRUNCATE is not a row level operation and ignores every policy. Roles
  -- holding the owner's privileges are left out: an owner can always
  -- truncate and that is covered by OWNER_BYPASS.
  SELECT 'HIGH',
         'TRUNCATE_IGNORES_POLICIES',
         t.schema_name, t.table_name,
         s.role_name,
         format('%s holds TRUNCATE on %s. TRUNCATE is not subject to row level security, so this role can remove every tenant''s rows.',
                s.role_name, t.qualified_name),
         format('REVOKE TRUNCATE ON %s FROM %I;', t.qualified_name, s.role_name)
  FROM tabs t
  JOIN subj s
    ON pg_catalog.has_table_privilege(s.role_oid, t.table_oid, 'TRUNCATE')
  WHERE t.rls_enabled
    AND row_security_audit.bypass_reason(s.role_oid, t.table_oid) IS NULL
    AND NOT pg_catalog.pg_has_role(s.role_oid, t.owner_oid, 'USAGE')

  UNION ALL

  -- A partition or inheritance child can be queried by name, and only the
  -- policies of the table named in the query apply.
  SELECT 'HIGH',
         'CHILD_TABLE_DIRECT_ACCESS',
         c.schema_name, c.table_name,
         x.role_names,
         format('%s is a child of %s, which has row level security, but the child has none and %s can query it by name. Policies on the parent do not apply to a query that names the child.',
                c.qualified_name, x.parent_names, x.role_names),
         format('REVOKE ALL ON %s FROM the listed roles, since access through the parent needs no grant on the child, or enable row level security on the child with the same policies.',
                c.qualified_name)
  FROM tabs c
  CROSS JOIN LATERAL (
    SELECT (SELECT string_agg(p.qualified_name, ', ' ORDER BY p.qualified_name)
            FROM ancestry a
            JOIN tabs p ON p.table_oid = a.ancestor_oid
            WHERE a.child_oid = c.table_oid AND p.rls_enabled) AS parent_names,
           (SELECT row_security_audit.name_list(array_agg(s.role_name))
            FROM subj s
            WHERE NOT s.has_bypassrls
              AND NOT pg_catalog.pg_has_role(s.role_oid, c.owner_oid, 'USAGE')
              AND (row_security_audit.can_run(s.role_oid, c.table_oid, 'SELECT')
                   OR row_security_audit.can_run(s.role_oid, c.table_oid, 'INSERT')
                   OR row_security_audit.can_run(s.role_oid, c.table_oid, 'UPDATE')
                   OR row_security_audit.can_run(s.role_oid, c.table_oid, 'DELETE'))) AS role_names
  ) x
  WHERE NOT c.rls_enabled
    AND x.parent_names IS NOT NULL
    AND x.role_names IS NOT NULL

  UNION ALL

  -- Views and materialized views that read a protected table as a role
  -- other than the caller.
  SELECT CASE WHEN ve.bypass_reason IS NOT NULL THEN 'HIGH' ELSE 'MEDIUM' END,
         CASE WHEN ve.view_kind = 'm' THEN 'MATVIEW_SNAPSHOT_UNFILTERED'
              WHEN ve.bypass_reason IS NOT NULL THEN 'VIEW_BYPASSES_POLICIES'
              ELSE 'VIEW_CHECKED_AS_OWNER' END,
         ve.view_schema, ve.view_name,
         x.role_names,
         CASE
           WHEN ve.view_kind = 'm' AND ve.bypass_reason IS NOT NULL
             THEN format('Materialized view %s stores rows of %s as read by %s (%s). The snapshot holds every tenant and is readable by %s.',
                         ve.view_qualified_name, ve.table_qualified_name, ve.checked_as,
                         ve.bypass_reason, x.role_names)
           WHEN ve.view_kind = 'm'
             THEN format('Materialized view %s stores the rows of %s that %s could see at refresh time. Every reader gets that same set: %s.',
                         ve.view_qualified_name, ve.table_qualified_name, ve.checked_as, x.role_names)
           WHEN ve.bypass_reason IS NOT NULL
             THEN format('View %s reads %s as %s (%s), not as the caller. Readers %s see rows the policies would hide.',
                         ve.view_qualified_name, ve.table_qualified_name, ve.checked_as,
                         ve.bypass_reason, x.role_names)
           ELSE format('View %s reads %s with the policies of %s instead of the caller''s. Readers %s get the row set of that role.',
                       ve.view_qualified_name, ve.table_qualified_name, ve.checked_as, x.role_names)
         END,
         CASE WHEN ve.view_kind = 'm'
              THEN format('REVOKE SELECT ON %s from roles that must not see every tenant, or serve it through a view that filters by the caller.',
                          ve.view_qualified_name)
              WHEN current_setting('server_version_num')::int >= 150000
              THEN format('ALTER VIEW %s SET (security_invoker = true);', ve.view_qualified_name)
              ELSE format('Upgrade to PostgreSQL 15 for security_invoker, or repeat the filter inside the view %s and revoke direct grants.',
                          ve.view_qualified_name)
         END
  FROM vexp ve
  CROSS JOIN LATERAL (
    SELECT row_security_audit.name_list(array_agg(s.role_name)) AS role_names
    FROM subj s
    WHERE row_security_audit.bypass_reason(s.role_oid, ve.table_oid) IS NULL
      AND NOT pg_catalog.pg_has_role(s.role_oid, ve.checker_oid, 'USAGE')
      AND (row_security_audit.can_run(s.role_oid, ve.view_oid, 'SELECT')
           OR (ve.view_kind = 'v'
               AND (row_security_audit.can_run(s.role_oid, ve.view_oid, 'INSERT')
                    OR row_security_audit.can_run(s.role_oid, ve.view_oid, 'UPDATE')
                    OR row_security_audit.can_run(s.role_oid, ve.view_oid, 'DELETE'))))
  ) x
  WHERE x.role_names IS NOT NULL

  UNION ALL

  -- SECURITY DEFINER function owned by a role that skips row security on
  -- a table the function body mentions.
  SELECT 'HIGH',
         'DEFINER_FUNCTION_BYPASSES_POLICIES',
         f.schema_name, f.function_name,
         row_security_audit.name_list(f.callers),
         format('SECURITY DEFINER function %s runs as %s, which skips row security on %s. It is executable by %s%s.',
                f.signature, f.owner_name,
                array_to_string(f.bypassed_tables, ', '),
                row_security_audit.name_list(f.callers),
                CASE WHEN f.public_execute THEN ' through the default PUBLIC grant' ELSE '' END),
         format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC; grant it only where needed and filter by the caller inside the body, or make it SECURITY INVOKER.',
                f.signature)
  FROM definers f
  WHERE cardinality(f.bypassed_tables) > 0
    AND cardinality(f.callers) > 0

  UNION ALL

  -- Same kind of function with no pinned search_path. A caller who can
  -- create objects in a schema on the path can swap what the body calls.
  SELECT 'MEDIUM',
         'DEFINER_FUNCTION_MUTABLE_SEARCH_PATH',
         f.schema_name, f.function_name,
         row_security_audit.name_list(f.callers),
         format('SECURITY DEFINER function %s runs as %s, which skips row security on at least one table, and has no search_path setting. It is executable by %s.',
                f.signature, f.owner_name, row_security_audit.name_list(f.callers)),
         format('ALTER FUNCTION %s SET search_path = pg_catalog, %I;', f.signature, f.schema_name)
  FROM definers f
  WHERE f.owner_bypasses_any
    AND NOT f.search_path_pinned
    AND cardinality(f.callers) > 0

  UNION ALL

  -- Restrictive policies only narrow what permissive policies allow. With
  -- no permissive policy for a command the result is always empty.
  SELECT 'MEDIUM',
         'RESTRICTIVE_WITHOUT_PERMISSIVE',
         t.schema_name, t.table_name,
         NULL,
         format('%s has RESTRICTIVE policies for %s but no PERMISSIVE policy for the same command. Restrictive policies cannot grant access, so these commands return or accept nothing.',
                t.qualified_name, x.commands),
         format('Add a PERMISSIVE policy on %s for %s, or change the existing policy with a drop and create AS PERMISSIVE.',
                t.qualified_name, x.commands)
  FROM tabs t
  CROSS JOIN LATERAL (
    SELECT string_agg(cmd.command, ', ' ORDER BY cmd.ord) AS commands
    FROM (VALUES ('SELECT', 1), ('INSERT', 2), ('UPDATE', 3), ('DELETE', 4)) AS cmd(command, ord)
    WHERE EXISTS (SELECT 1 FROM pols p
                  WHERE p.table_oid = t.table_oid AND NOT p.is_permissive
                    AND p.command IN (cmd.command, 'ALL'))
      AND NOT EXISTS (SELECT 1 FROM pols p
                      WHERE p.table_oid = t.table_oid AND p.is_permissive
                        AND p.command IN (cmd.command, 'ALL'))
  ) x
  WHERE t.rls_enabled
    AND x.commands IS NOT NULL

  UNION ALL

  -- A SELECT or ALL policy whose subquery reads the table it protects. The
  -- inner read applies the same policy again and the server raises
  -- "infinite recursion detected in policy" at query time.
  SELECT 'MEDIUM',
         'POLICY_SELF_REFERENCE',
         p.schema_name, p.table_name,
         array_to_string(p.role_names, ', '),
         format('Policy %I on %s selects from %s inside its own condition. The server rejects such a query with an infinite recursion error as soon as the policy is evaluated.',
                p.policy_name, p.qualified_name, p.qualified_name),
         'Move the lookup into a SECURITY DEFINER function with a pinned search_path that reads the table, or keep the attribute in a separate table.'
  FROM pols p
  WHERE p.expr_text ~* ('(FROM|JOIN)\s+(ONLY\s+)?('
                        || row_security_audit.regex_quote(pg_catalog.quote_ident(p.schema_name))
                        || '\.)?'
                        || row_security_audit.regex_quote(pg_catalog.quote_ident(p.table_name))
                        || '(\s|\)|$)')
    AND p.command IN ('SELECT', 'ALL')

  UNION ALL

  -- Two protected tables whose policies read each other.
  SELECT 'MEDIUM',
         'POLICY_MUTUAL_REFERENCE',
         p.schema_name, p.table_name,
         array_to_string(p.role_names, ', '),
         format('Policy %I on %s reads %s, and a policy on %s reads %s back. Evaluating either one recurses into the other and fails with an infinite recursion error.',
                p.policy_name, p.qualified_name, o.qualified_name, o.qualified_name, p.qualified_name),
         'Break the cycle by moving one of the lookups into a SECURITY DEFINER function with a pinned search_path.'
  FROM pols p
  JOIN policy_reads pr ON pr.policy_oid = p.policy_oid
  JOIN tabs o ON o.table_oid = pr.read_table_oid AND o.rls_enabled
  JOIN tabs t ON t.table_oid = p.table_oid AND t.rls_enabled
  WHERE pr.is_read_policy
    AND EXISTS (SELECT 1 FROM policy_reads back
                WHERE back.table_oid = pr.read_table_oid
                  AND back.read_table_oid = p.table_oid
                  AND back.is_read_policy)

  UNION ALL

  -- A policy reads another protected table. That inner read is filtered by
  -- the caller's policies on the other table, which is easy to forget.
  SELECT 'LOW',
         'POLICY_READS_PROTECTED_TABLE',
         p.schema_name, p.table_name,
         array_to_string(p.role_names, ', '),
         format('Policy %I on %s reads %s, which has row level security of its own. The subquery only sees the rows the caller may see there, so a missing policy on %s silently empties %s.',
                p.policy_name, p.qualified_name, o.qualified_name, o.qualified_name, p.qualified_name),
         format('Confirm every role in the policy has a SELECT policy on %s that covers the rows the lookup needs.',
                o.qualified_name)
  FROM pols p
  JOIN policy_reads pr ON pr.policy_oid = p.policy_oid
  JOIN tabs o ON o.table_oid = pr.read_table_oid AND o.rls_enabled
  WHERE NOT (pr.is_read_policy
             AND EXISTS (SELECT 1 FROM policy_reads back
                         WHERE back.table_oid = pr.read_table_oid
                           AND back.read_table_oid = p.table_oid
                           AND back.is_read_policy))

  UNION ALL

  -- None of the columns the policy filters on leads an index, so every
  -- query pays a full scan to apply the policy.
  SELECT 'MEDIUM',
         'POLICY_COLUMN_UNINDEXED',
         p.schema_name, p.table_name,
         NULL,
         format('Policy %I on %s filters on %s and no index starts with any of those columns. The table has about %s rows, so each query scans all of them to apply the policy.',
                p.policy_name, p.qualified_name, x.column_names, t.estimated_rows),
         format('CREATE INDEX CONCURRENTLY ON %s (%s);', p.qualified_name, x.first_column)
  FROM pols p
  JOIN tabs t ON t.table_oid = p.table_oid
  CROSS JOIN lim
  CROSS JOIN LATERAL (
    SELECT string_agg(pg_catalog.quote_ident(pc.column_name), ', ' ORDER BY pc.column_number) AS column_names,
           (array_agg(pg_catalog.quote_ident(pc.column_name) ORDER BY pc.column_number))[1] AS first_column,
           bool_or(EXISTS (SELECT 1 FROM pg_catalog.pg_index i
                           WHERE i.indrelid = p.table_oid
                             AND i.indisvalid
                             AND i.indpred IS NULL
                             AND i.indkey[0] = pc.column_number)) AS any_indexed
    FROM pcols pc
    WHERE pc.policy_oid = p.policy_oid
      AND pc.on_policy_table
      AND pc.column_type <> 'pg_catalog.bool'::regtype
  ) x
  WHERE t.rls_enabled
    AND t.estimated_rows >= lim.large_rows
    AND x.column_names IS NOT NULL
    AND NOT x.any_indexed

  UNION ALL

  -- A session function called bare in a policy is evaluated for each row.
  -- Wrapped in a scalar subquery it is evaluated once per statement.
  SELECT CASE WHEN t.estimated_rows >= lim.large_rows THEN 'MEDIUM' ELSE 'LOW' END,
         'POLICY_PER_ROW_FUNCTION',
         p.schema_name, p.table_name,
         NULL,
         format('Policy %I on %s calls a session function directly in its condition, so the planner evaluates it once per row. About %s rows.',
                p.policy_name, p.qualified_name, t.estimated_rows),
         'Wrap the call in a scalar subquery, for example (SELECT auth.uid()) or (SELECT current_setting(''app.tenant_id'', true)), so it becomes an InitPlan that runs once.'
  FROM pols p
  JOIN tabs t ON t.table_oid = p.table_oid
  CROSS JOIN lim
  WHERE t.rls_enabled
    AND regexp_replace(
          p.expr_text,
          '\(\s*SELECT\s+[\s(]*(auth\.[a-z_]+|current_setting)\s*\(',
          ' ', 'gi') ~* '(\mauth\.(uid|jwt|role|email)|\mcurrent_setting)\s*\('

  UNION ALL

  -- current_setting with one argument raises an error when the setting was
  -- never set in the session.
  SELECT 'LOW',
         'POLICY_SETTING_NOT_OPTIONAL',
         p.schema_name, p.table_name,
         NULL,
         format('Policy %I on %s calls current_setting with one argument. A session that never set the parameter gets an error on every query against the table instead of an empty result.',
                p.policy_name, p.qualified_name),
         'Pass true as the second argument and wrap the result in nullif(..., '''') so an unset or reset parameter compares as NULL and matches no row.'
  FROM pols p
  WHERE p.expr_text ~* '\mcurrent_setting\s*\(\s*''[^'']*''(::text)?\s*\)'

  UNION ALL

  -- Row security is on and there is no policy at all: default deny.
  SELECT 'LOW',
         'RLS_ENABLED_NO_POLICY',
         t.schema_name, t.table_name,
         x.role_names,
         format('%s has row level security enabled and no policy, so it is default deny. Roles with privileges on it that get empty results instead of an error: %s.',
                t.qualified_name, x.role_names),
         format('Add the intended policies on %s, or revoke the grants if only bypassing roles should use the table.',
                t.qualified_name)
  FROM tabs t
  CROSS JOIN LATERAL (
    SELECT row_security_audit.name_list(array_agg(DISTINCT m.role_name)) AS role_names
    FROM matrix m
    WHERE m.table_oid = t.table_oid
      AND m.access_mode = 'DENIED'
      AND NOT m.holds_owner_privileges
  ) x
  WHERE t.rls_enabled
    AND t.policy_count = 0
    AND x.role_names IS NOT NULL

  UNION ALL

  -- Roles holding a privilege for a command no policy lets them use. The
  -- owner of a forced table is skipped, that is the normal migration setup.
  -- Roles with the same unusable command set on a table share one finding.
  SELECT 'LOW',
         'GRANT_WITHOUT_POLICY',
         g.schema_name, g.table_name,
         row_security_audit.name_list(array_agg(g.role_name)),
         format('%s on %I.%I is granted to %s but no permissive policy covers it for them. The statements succeed and touch zero rows, or fail the row check on insert.',
                g.commands, g.schema_name, g.table_name,
                row_security_audit.name_list(array_agg(g.role_name))),
         format('Add a policy for %s on %I.%I that names these roles, or revoke the unused privilege.',
                g.commands, g.schema_name, g.table_name)
  FROM (
    SELECT m.schema_name, m.table_name, m.role_name::text AS role_name,
           string_agg(m.command, ', ' ORDER BY m.command) AS commands
    FROM matrix m
    JOIN tabs t ON t.table_oid = m.table_oid
    WHERE m.access_mode = 'DENIED'
      AND NOT m.holds_owner_privileges
      AND t.policy_count > 0
    GROUP BY m.schema_name, m.table_name, m.role_name
  ) g
  GROUP BY g.schema_name, g.table_name, g.commands

  UNION ALL

  -- A policy names a role that has no privilege for the policy's command.
  SELECT 'LOW',
         'POLICY_WITHOUT_GRANT',
         p.schema_name, p.table_name,
         rf.role_name,
         format('Policy %I on %s is for %s to role %s, which holds no %s privilege on the table. The policy can never take effect.',
                p.policy_name, p.qualified_name, p.command, rf.role_name,
                CASE WHEN p.command = 'ALL' THEN 'SELECT, INSERT, UPDATE or DELETE' ELSE p.command END),
         format('GRANT the privilege on %s to %I, or drop the policy.', p.qualified_name, rf.role_name)
  FROM pols p
  CROSS JOIN LATERAL unnest(p.role_oids) AS pr(role_oid)
  JOIN rolefacts rf ON rf.role_oid = pr.role_oid
  WHERE NOT rf.is_superuser
    AND NOT EXISTS (
      SELECT 1
      FROM (VALUES ('SELECT'), ('INSERT'), ('UPDATE'), ('DELETE')) AS cmd(command)
      WHERE p.command IN (cmd.command, 'ALL')
        AND row_security_audit.can_run(rf.role_oid, p.table_oid, cmd.command))

  UNION ALL

  -- Unique constraints are enforced across all rows, hidden ones included.
  -- A unique violation tells a caller that a value exists in another tenant.
  SELECT 'LOW',
         'UNIQUE_INDEX_CROSS_TENANT',
         t.schema_name, t.table_name,
         NULL,
         format('Unique index %I on %s does not include any column the policies filter on (%s). A duplicate key error reveals that a value exists in rows the caller cannot see.',
                ic.relname, t.qualified_name, x.key_columns),
         format('Recreate the unique index with the filter column first, for example (%s, ...), so uniqueness is scoped to what the caller can see.',
                x.first_key)
  FROM tabs t
  JOIN pg_catalog.pg_index i
    ON i.indrelid = t.table_oid AND i.indisunique AND NOT i.indisprimary AND i.indisvalid
  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
  CROSS JOIN LATERAL (
    SELECT string_agg(DISTINCT pg_catalog.quote_ident(pc.column_name), ', ') AS key_columns,
           min(pg_catalog.quote_ident(pc.column_name)) AS first_key,
           bool_or(pc.column_number = ANY (i.indkey::int2[])) AS covered
    FROM pcols pc
    WHERE pc.table_oid = t.table_oid
      AND pc.on_policy_table
      AND pc.column_type <> 'pg_catalog.bool'::regtype
  ) x
  WHERE t.rls_enabled
    AND x.key_columns IS NOT NULL
    AND NOT x.covered
    AND EXISTS (SELECT 1 FROM matrix m
                WHERE m.table_oid = t.table_oid
                  AND m.command IN ('INSERT', 'UPDATE')
                  AND m.access_mode <> 'BYPASS')

  UNION ALL

  -- The filter column allows NULL. A row with NULL there matches no
  -- equality policy and becomes invisible to every non bypassing role. Only
  -- policies that read a single column of their table are considered, since
  -- that column is then unambiguously the filter key.
  SELECT 'LOW',
         'POLICY_COLUMN_NULLABLE',
         t.schema_name, t.table_name,
         NULL,
         format('Column %I of %s is used by policies and allows NULL. A row with NULL in it matches no equality test, so it is orphaned for every role that does not bypass row security.',
                pc.column_name, t.qualified_name),
         format('ALTER TABLE %s ALTER COLUMN %I SET NOT NULL; after backfilling existing rows.',
                t.qualified_name, pc.column_name)
  FROM tabs t
  JOIN (SELECT DISTINCT k.table_oid, k.column_name, k.column_number, k.is_not_null, k.column_type
        FROM pcols k
        WHERE k.on_policy_table
          AND (SELECT count(*) FROM pcols o
               WHERE o.policy_oid = k.policy_oid AND o.on_policy_table) = 1) pc
    ON pc.table_oid = t.table_oid
  WHERE t.rls_enabled
    AND NOT pc.is_not_null
    AND pc.column_type <> 'pg_catalog.bool'::regtype
)
SELECT raw.severity,
       raw.check_id,
       raw.schema_name,
       raw.object_name,
       raw.subject,
       raw.detail,
       raw.remediation,
       CASE raw.severity WHEN 'HIGH' THEN 1 WHEN 'MEDIUM' THEN 2 ELSE 3 END AS severity_rank
FROM raw;

-- ---------------------------------------------------------------------
-- 9. Summary and CI gate
-- ---------------------------------------------------------------------

CREATE VIEW row_security_audit.summary AS
SELECT f.severity,
       f.check_id,
       count(*) AS findings,
       count(DISTINCT (f.schema_name, f.object_name)) AS objects
FROM row_security_audit.findings f
GROUP BY f.severity, f.severity_rank, f.check_id
ORDER BY f.severity_rank, count(*) DESC, f.check_id;

-- Number of findings at or above a severity. Unknown input counts
-- everything, so a typo in a pipeline fails closed instead of passing.
CREATE OR REPLACE FUNCTION row_security_audit.finding_count(p_min_severity text DEFAULT 'HIGH')
RETURNS bigint
LANGUAGE sql STABLE
AS $fn$
  SELECT count(*)
  FROM row_security_audit.findings f
  WHERE f.severity_rank <= CASE upper(btrim(coalesce(p_min_severity, '')))
                             WHEN 'HIGH' THEN 1
                             WHEN 'MEDIUM' THEN 2
                             ELSE 3
                           END;
$fn$;

COMMIT;

SELECT severity, check_id, findings, objects
FROM row_security_audit.summary;
