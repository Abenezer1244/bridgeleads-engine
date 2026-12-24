-- ============================================================================
-- provision_rls_roles.sql — least-privilege DB roles for the RLS cutover
-- ----------------------------------------------------------------------------
-- Origin: SQL-injection audit (2026-06-02, Claude × Codex). No SQLi exists in
-- the app; the real blast-radius risk is the single over-privileged BYPASSRLS
-- role. This script creates two scoped login roles + verifies them. See:
--   tasks/rls-cutover-todo.md            (the staged plan)
--   docs/security/RLS-CUTOVER-RUNBOOK.md (how/when to run each phase)
--
-- THIS SCRIPT IS PHASE 0. It only CREATES roles + GRANTs table privileges and
-- verifies them. It does NOT change which role the app connects as, does NOT
-- enable RLS enforcement, and does NOT add the system-role policy carve-out
-- (Phase 2). Safe and inert until connection strings are repointed (Phase 3).
--
-- Run manually as a superuser / the schema owner, passing passwords as psql
-- variables so secrets never land in version control:
--
--   psql "$ADMIN_DATABASE_URL" \
--     -v app_pw="$(openssl rand -base64 32)" \
--     -v sys_pw="$(openssl rand -base64 32)" \
--     -v watch_pw="$(openssl rand -base64 32)" \
--     -f scripts/provision_rls_roles.sql
--
-- watch_pw is optional: without it the summons watcher role (Role 5) is not created and
-- its writes stay refused; a rerun never rotates an existing role's password.
--
-- Codex review (Phase 0 gate) drove the structure below:
--   * app role write-grants are split from read-only grants (least privilege);
--   * safety flags are re-asserted unconditionally on every run;
--   * passwords are set ONLY at role creation — a rerun does NOT rotate them
--     (so it can't silently break live connections after Phase 3);
--   * the whole thing runs in one transaction with up-front var validation;
--   * a DDL fail-fast aborts if either role can CREATE in schema public.
-- ============================================================================

\set ON_ERROR_STOP on

-- ── Validate required psql vars before touching anything ────────────────────
-- RAISE EXCEPTION (not \quit) so psql exits non-zero under ON_ERROR_STOP —
-- \quit exits 0 by default and would let automation treat a failed guard as
-- success (Codex re-review). RAISE aborts with a non-zero status portably.
\if :{?app_pw}
\else
  \echo '>>> ERROR: app_pw is not set. Pass  -v app_pw="$(openssl rand -base64 32)"'
  DO $$ BEGIN RAISE EXCEPTION 'app_pw not set'; END $$;
\endif
\if :{?sys_pw}
\else
  \echo '>>> ERROR: sys_pw is not set. Pass  -v sys_pw="$(openssl rand -base64 32)"'
  DO $$ BEGIN RAISE EXCEPTION 'sys_pw not set'; END $$;
\endif

BEGIN;

-- ── Role 1: bridgeleads_app — FastAPI request traffic ───────────────────────
-- Grants are scoped to exactly what the request path touches (verified against
-- src/api/routes/* and src/db/models.py). NO DELETE anywhere; NO write on
-- worker-only tables (results, job_logs, delivered_records, skip_trace_*).
SELECT NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_app') AS create_app \gset
\if :create_app
  CREATE ROLE bridgeleads_app LOGIN PASSWORD :'app_pw'
      NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
\else
  \echo '>>> Role bridgeleads_app already exists — password NOT rotated (by design).'
\endif
-- Re-assert LOGIN, then VERIFY the protected attributes (do NOT ALTER them):
-- Supabase's `postgres` admin is NOT a superuser, so it cannot ALTER the
-- SUPERUSER/BYPASSRLS attributes even to NO ("only roles with SUPERUSER may
-- alter roles with the SUPERUSER attribute"). CREATE already set them to the
-- safe defaults, and a non-superuser can never grant SUPERUSER/BYPASSRLS, so
-- they cannot drift upward — verifying is sufficient and portable. (Discovered
-- running this live against Supabase.)
ALTER ROLE bridgeleads_app LOGIN;
DO $verify_app$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_app'
               AND (rolsuper OR rolbypassrls)) THEN
        RAISE EXCEPTION 'bridgeleads_app must be NOSUPERUSER + NOBYPASSRLS';
    END IF;
END
$verify_app$;

GRANT USAGE ON SCHEMA public TO bridgeleads_app;

-- Tables the request path INSERTs/UPDATEs (create scraper/job, register/login,
-- password change, record-view upsert, referral grant). No DELETE — user
-- "deletes" are soft (jobs.status='cancelled', scraper_configs.active=false).
GRANT SELECT, INSERT, UPDATE ON
    users,              -- register (INSERT), password/profile/plan (UPDATE)
    scraper_configs,    -- create (INSERT), edit + soft-delete (UPDATE)
    jobs                -- create (INSERT), cancel (UPDATE)
TO bridgeleads_app;

-- SELECT + INSERT (append/read, never UPDATE/DELETE):
--   county_connectors — read registry + INSERT for POST /connectors (scrapers.py:313)
--   password_history  — read for reuse-check + append new rows (auth.py); rows are
--                       immutable audit history, so no UPDATE (Codex cross-phase review).
GRANT SELECT, INSERT ON county_connectors, password_history TO bridgeleads_app;

-- Read-only: the request path SELECTs these but never writes them.
-- results + job_logs are written only by Celery workers.
-- referral_events: /referral READS it; the WRITE is done by the SECURITY
-- DEFINER public.grant_referral_credit() (migration 029, runs as owner).
GRANT SELECT ON results, job_logs, referral_events,
    property_list_membership TO bridgeleads_app;

-- ── H1 drift tables (2026-06-12, Codex-consulted session 019ebbc2) ──────────
-- MFA tables (migrations 043/045). mfa_backup_codes is the SINGLE allowed app
-- DELETE: /auth/mfa/enable replaces the code set (auth.py:1209), /auth/mfa/disable
-- removes it (auth.py:1293), break-glass burns it (auth.py:701). Rows are the
-- caller's own secret hashes; the tenant policy bounds the blast radius. Codex
-- verdict: scoped grant beats SECURITY DEFINER fns here — do NOT generalize
-- app DELETE beyond this table (the verify block enforces that).
GRANT SELECT, INSERT, UPDATE, DELETE ON mfa_backup_codes TO bridgeleads_app;
-- mfa_break_glass_codes: app consumes (atomic UPDATE..RETURNING) + revokes
-- siblings — never INSERTs (operator script) and never DELETEs.
GRANT SELECT, UPDATE ON mfa_break_glass_codes TO bridgeleads_app;
-- Batch scrape (migration 050/052): POST /batches INSERTs the batch + the
-- durable pending batch_runs intent; GETs read both. Lifecycle UPDATEs are
-- worker-only (completion barrier, recovery sweep).
GRANT SELECT, INSERT ON scraper_batches, batch_runs TO bridgeleads_app;
-- audit_events (migration 055): audit_log() INSERTs from a background task
-- (security.py:546) with no user context — INSERT only, no app read path.
GRANT INSERT ON audit_events TO bridgeleads_app;
-- notifications (migration 065): system (workers) WRITEs; the app only READs
-- its own feed (GET) and UPDATEs read_at (mark-read). No app INSERT/DELETE.
GRANT SELECT, UPDATE ON notifications TO bridgeleads_app;
-- dialer_deliveries (migration 041): the dialer-replay route resets this
-- user's FAILED outbox rows to pending (UPDATE needs SELECT for its WHERE).
-- INSERT/DELETE stay worker-only.
GRANT SELECT, UPDATE ON dialer_deliveries TO bridgeleads_app;
-- pending_registrations (migration 074): the email-verified signup staging
-- table. The app (register) INSERTs a row; verify SELECTs the row and DELETEs
-- all sibling rows for the address. Pre-account (no user_id) so it is broad
-- like users. This is the SECOND allowlisted app DELETE (see the verify block) —
-- the row is unverified pre-account staging, not tenant data.
GRANT SELECT, INSERT, DELETE ON pending_registrations TO bridgeleads_app;
-- stripe_webhook_events (migration 095): the Stripe webhook (API, no tenant GUC)
-- checks and records handled event ids in its own transaction. Not tenant data.
-- Append-only: no UPDATE, no DELETE.
GRANT SELECT, INSERT ON stripe_webhook_events TO bridgeleads_app;
-- mfa_challenge_claims (184): MFA / break-glass redeem claims a challenge jti
-- (INSERT ... RETURNING) in the transaction that spends the factor. Not tenant
-- data. Append-only for the app: no UPDATE, no DELETE (the beat purges).
GRANT SELECT, INSERT ON mfa_challenge_claims TO bridgeleads_app;

-- api_keys (192): public API keys. SELECT/INSERT/UPDATE are tenant-bound by
-- policy; the one pre-tenant lookup is api_key_for_auth(key_id) (SECURITY DEFINER).
-- Column UPDATE only: revoking and the last-used stamp, never owner/hash/scopes.
-- The table-wide REVOKE comes first: it would also strip the column grant.
REVOKE UPDATE ON api_keys FROM bridgeleads_app;
GRANT SELECT, INSERT ON api_keys TO bridgeleads_app;
GRANT UPDATE (last_used_at, revoked_at) ON api_keys TO bridgeleads_app;
REVOKE ALL ON FUNCTION public.api_key_for_auth(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.api_key_for_auth(text) TO bridgeleads_app;

-- contact_lookup_* (migration 101): the "look up contacts" action ledger.
-- The API creates an action and its quoted set at confirm time and reads the
-- status page; it never transitions a verdict. UPDATE is granted on the ACTION
-- only, for the API's own created -> dispatching hop. The verdict table gets
-- SELECT + INSERT and no UPDATE, and the event log is append-only for BOTH
-- roles -- history the writer can edit is not evidence in a billing dispute.
-- A grant cannot express "insert only an INITIAL verdict"; migration 101's
-- trigger does that.
-- MUST come before the column grant below. A table-level REVOKE also
-- revokes the matching COLUMN privileges (verified against Postgres, not
-- assumed), so running it later in this file would silently strip the
-- column grant and leave the API unable to dispatch at all. This is also
-- the convergence step for a database that received an earlier grant: it
-- wipes the old table-wide UPDATE AND the old four-column grant alike.
REVOKE UPDATE ON contact_lookup_actions FROM bridgeleads_app;
GRANT SELECT, INSERT ON contact_lookup_actions TO bridgeleads_app;
-- Column-level, not table-wide. A policy constrains WHICH ROWS and never
-- WHICH COLUMNS, so a table-wide UPDATE here would let the request path
-- rewrite unit_price_cents, the aggregated counts, billable_rows or the
-- fencing lease. dispatched_at is the one column the API writes after
-- creating the action; it never changes status (Codex rounds 17 and 19).
GRANT UPDATE (dispatched_at) ON contact_lookup_actions TO bridgeleads_app;
GRANT SELECT, INSERT ON contact_lookup_action_results TO bridgeleads_app;
GRANT SELECT, INSERT ON contact_lookup_action_events TO bridgeleads_app;

-- Profile & account (migration 111). The user's own avatar, login sessions and
-- pending email change: the API creates and updates its own rows. No DELETE:
-- removing an avatar NULLs `image`, signing a session out sets `revoked_at`, a
-- replaced email request becomes status 'superseded'.
GRANT SELECT, INSERT, UPDATE ON user_avatars, user_sessions, pending_email_changes
    TO bridgeleads_app;
-- audit_events: the app may READ its OWN rows (Settings > Security recent
-- activity; the policy bounds it to the tenant GUC). Still no UPDATE/DELETE.
GRANT SELECT ON audit_events TO bridgeleads_app;

-- Converge to least privilege regardless of any prior (over-)grant: GRANT does
-- not remove privileges an earlier version of this script handed out, so
-- explicitly REVOKE everything the app must NOT hold (Codex review). DELETE is
-- never granted to the app on any table.
REVOKE DELETE ON users, scraper_configs, jobs FROM bridgeleads_app;
REVOKE UPDATE, DELETE ON county_connectors, password_history FROM bridgeleads_app;
REVOKE INSERT, UPDATE, DELETE ON
    results, job_logs, referral_events,
    property_list_membership FROM bridgeleads_app;
-- county_records (119): no app reader or writer is left (UX 3.13, #522); only the
-- worker's weekly purge touches it.
REVOKE ALL ON county_records FROM bridgeleads_app;
REVOKE ALL ON
    delivered_records, pending_skip_trace_rows, skip_trace_queues,
    skip_trace_cache, skip_trace_meter_events FROM bridgeleads_app;
-- nts_notices (058): shared trustee-sale cache, system-written only; the app
-- reads auction data off Result columns, never this table.
REVOKE ALL ON nts_notices FROM bridgeleads_app;
-- H1 drift tables — converge to exactly the grants above:
REVOKE INSERT, DELETE ON mfa_break_glass_codes FROM bridgeleads_app;
REVOKE UPDATE, DELETE ON scraper_batches, batch_runs FROM bridgeleads_app;
REVOKE UPDATE, DELETE ON audit_events FROM bridgeleads_app;
-- Profile & account (111): never an app DELETE (removal is NULL / revoked_at / status).
REVOKE DELETE ON user_avatars, user_sessions, pending_email_changes FROM bridgeleads_app;
REVOKE INSERT, DELETE ON dialer_deliveries FROM bridgeleads_app;
-- notifications (065): app gets SELECT + UPDATE only; system writes the feed.
REVOKE INSERT, DELETE ON notifications FROM bridgeleads_app;
-- stripe_webhook_events (095): append-only ledger.
REVOKE UPDATE, DELETE ON stripe_webhook_events FROM bridgeleads_app;
REVOKE UPDATE, DELETE ON mfa_challenge_claims FROM bridgeleads_app;
REVOKE DELETE ON api_keys FROM bridgeleads_app;
-- webhook_* (196, 199): the app manages its own endpoints, reads its own history (never a
-- lease) and keeps its retry records (200). After this REVOKE, which would strip column
-- grants made earlier.
REVOKE ALL ON webhook_endpoints, webhook_events, webhook_deliveries, webhook_requests FROM bridgeleads_app;
GRANT SELECT, DELETE ON webhook_endpoints TO bridgeleads_app;
GRANT INSERT (id, user_id, url, description, event_types, secret) ON webhook_endpoints TO bridgeleads_app;
GRANT UPDATE (description, event_types, enabled, disabled_reason, failing_since, secret, prev_secret, prev_secret_expires_at) ON webhook_endpoints TO bridgeleads_app;
GRANT SELECT (id, user_id, type, data, created_at) ON webhook_events TO bridgeleads_app;
GRANT SELECT (id, user_id, event_id, endpoint_id, status, attempts, next_attempt_at, last_status_code, last_error, created_at, delivered_at, retried_at) ON webhook_deliveries TO bridgeleads_app;
GRANT SELECT, INSERT ON webhook_requests TO bridgeleads_app;
-- Test sends and the one manual retry (201): these functions, never a write of its own.
REVOKE ALL ON FUNCTION public.create_webhook_test(uuid), public.retry_webhook_delivery(uuid, uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.create_webhook_test(uuid), public.retry_webhook_delivery(uuid, uuid) TO bridgeleads_app;
-- contact_lookup_* (101): no DELETE anywhere; no UPDATE on verdicts or
-- events. The action's table-wide UPDATE revoke is NOT here: it has to run
-- before the column grant, so it lives with the grants above.
REVOKE DELETE ON contact_lookup_actions FROM bridgeleads_app;
REVOKE UPDATE, DELETE ON contact_lookup_action_results FROM bridgeleads_app;
REVOKE UPDATE, DELETE ON contact_lookup_action_events FROM bridgeleads_app;

-- Hard-fail if the app role still holds any DELETE (allowlisted exceptions:
-- mfa_backup_codes — H1 grant block; pending_registrations — verify drops the
-- address's sibling staging rows; webhook_endpoints — the owner deletes one), or any write on the read-only / no-app
-- tables — so a stale over-grant cannot survive a rerun.
DO $verify$
DECLARE bad int;
BEGIN
    SELECT COUNT(*) INTO bad FROM information_schema.role_table_grants
    WHERE grantee = 'bridgeleads_app'
      AND (
        (privilege_type = 'DELETE'
            AND table_name NOT IN ('mfa_backup_codes', 'pending_registrations',
                                   'webhook_endpoints'))
        OR (privilege_type IN ('INSERT', 'UPDATE')
            AND table_name IN ('results', 'job_logs', 'referral_events',
                               'property_list_membership'))
        OR (privilege_type = 'UPDATE'
            AND table_name IN ('county_connectors', 'password_history'))
        OR table_name IN ('delivered_records', 'pending_skip_trace_rows',
                          'skip_trace_queues', 'skip_trace_cache', 'skip_trace_meter_events',
                          'nts_notices', 'county_records')
        -- H1 drift tables:
        OR (privilege_type = 'INSERT'
            AND table_name IN ('mfa_break_glass_codes', 'dialer_deliveries',
                               'notifications'))
        OR (privilege_type = 'UPDATE'
            AND table_name IN ('scraper_batches', 'batch_runs', 'audit_events'))
        -- audit_events SELECT is allowed since 111 (own rows, policy-bounded).
        -- contact_lookup_* (101): the API may never transition a verdict or
        -- rewrite history. Its UPDATE on contact_lookup_actions is COLUMN
        -- level, which information_schema.role_table_grants does not report
        -- at all, so a table-level UPDATE appearing here means the narrow
        -- grant was replaced by a table-wide one.
        OR (privilege_type = 'UPDATE'
            AND table_name IN ('contact_lookup_actions',
                               'contact_lookup_action_results',
                               'contact_lookup_action_events'))
      );
    IF bad > 0 THEN
        RAISE EXCEPTION 'provision_rls_roles: bridgeleads_app still holds % '
            'disallowed privilege(s) — least-privilege convergence failed', bad;
    END IF;

    -- contact_lookup_actions: the check above cannot see column grants, so it
    -- passed while the API held NO update at all (Codex round 19). Ask for
    -- EFFECTIVE privilege instead: has_*_privilege takes the role explicitly
    -- and folds in PUBLIC, inheritance and table-wide grants, where
    -- information_schema.column_privileges is filtered by the CURRENT user's
    -- role membership. Exactly dispatched_at, nothing wider, nothing missing.
    IF has_table_privilege('bridgeleads_app', 'public.contact_lookup_actions', 'UPDATE') THEN
        RAISE EXCEPTION 'provision_rls_roles: bridgeleads_app holds table-wide '
            'UPDATE on contact_lookup_actions; it may update dispatched_at only';
    END IF;
    IF NOT has_column_privilege('bridgeleads_app', 'public.contact_lookup_actions',
                                'dispatched_at', 'UPDATE') THEN
        RAISE EXCEPTION 'provision_rls_roles: bridgeleads_app cannot UPDATE '
            'contact_lookup_actions.dispatched_at; the API could not record a dispatch';
    END IF;
    SELECT COUNT(*) INTO bad FROM pg_attribute
    WHERE attrelid = 'public.contact_lookup_actions'::regclass
      AND attnum > 0 AND NOT attisdropped
      AND attname <> 'dispatched_at'
      AND has_column_privilege('bridgeleads_app', 'public.contact_lookup_actions',
                               attname::text, 'UPDATE');
    IF bad > 0 THEN
        RAISE EXCEPTION 'provision_rls_roles: bridgeleads_app can UPDATE % '
            'column(s) of contact_lookup_actions besides dispatched_at', bad;
    END IF;
END
$verify$;

-- Deliberately NOT granted to bridgeleads_app (worker-only, no request-path
-- access): delivered_records, skip_trace_cache, skip_trace_queues,
-- pending_skip_trace_rows, skip_trace_meter_events. The Tracerfy webhook
-- dispatches to a Celery worker via .delay() (webhooks.py:134), so all
-- skip-trace billing writes land on bridgeleads_system, not here.

-- ✅ H1 RESOLVED (2026-06-12) — the MFA-table grant question this block used to
--   track is settled: mfa_backup_codes gets the single allowlisted app DELETE
--   (grant block above), mfa_break_glass_codes is SELECT/UPDATE only, and the
--   verify block allowlists exactly that. See tasks/todo.md (H1) for the design
--   record and the Codex consult that picked scoped-grant over SECURITY DEFINER.

GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO bridgeleads_app;

-- ── Role 2: bridgeleads_system — Celery workers + scheduler ──────────────────
-- Cross-tenant ingest/canary/watchdog/retention. SELECT/INSERT/UPDATE on all,
-- DELETE only where the code physically deletes (county_records retention,
-- src/workers/scheduler_helpers/county.py). NOBYPASSRLS — gets a named-role policy
-- carve-out in Phase 2 instead of bypassing RLS wholesale.
SELECT NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') AS create_sys \gset
\if :create_sys
  CREATE ROLE bridgeleads_system LOGIN PASSWORD :'sys_pw'
      NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
\else
  \echo '>>> Role bridgeleads_system already exists — password NOT rotated (by design).'
\endif
-- Re-assert LOGIN + VERIFY (not ALTER) the protected attributes — see the
-- bridgeleads_app note above (Supabase admin is not a superuser).
ALTER ROLE bridgeleads_system LOGIN;
DO $verify_sys$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system'
               AND (rolsuper OR rolbypassrls)) THEN
        RAISE EXCEPTION 'bridgeleads_system must be NOSUPERUSER + NOBYPASSRLS';
    END IF;
END
$verify_sys$;

GRANT USAGE ON SCHEMA public TO bridgeleads_system;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO bridgeleads_system;
GRANT DELETE ON county_records TO bridgeleads_system;   -- scheduler_helpers/county.py retention only
GRANT DELETE ON property_list_membership TO bridgeleads_system;  -- overlap rollup retention prune
-- tasks.py releases THIS job's cross-job dedup claims when the export upload to
-- R2 fails (no deliverable produced) so the never-delivered, unbilled leads
-- aren't treated as duplicates on a re-scrape. Without DELETE the cleanup would
-- silently fail under the cutover role and orphan the claims.
GRANT DELETE ON delivered_records TO bridgeleads_system;  -- upload-failure dedup-claim release
-- H1: operator MFA reset (scripts/reset_user_mfa.py:92, runs via railway worker)
-- physically DELETEs both MFA tables.
GRANT DELETE ON mfa_backup_codes, mfa_break_glass_codes TO bridgeleads_system;
-- pending_registrations (074): the worker dispatcher SELECTs + UPDATEs rows
-- (outbox send) and the hourly purge DELETEs expired rows. SELECT/UPDATE come
-- from the ALL TABLES grant above; DELETE is granted explicitly here.
GRANT DELETE ON pending_registrations TO bridgeleads_system;
-- mfa_challenge_claims (184): the hourly beat deletes expired claims.
GRANT SELECT ON mfa_challenge_claims TO bridgeleads_system;
GRANT DELETE ON mfa_challenge_claims TO bridgeleads_system;
-- ...and nothing the ALL TABLES grant above handed it: the claims are the API's.
REVOKE INSERT, UPDATE ON mfa_challenge_claims FROM bridgeleads_system;
-- api_keys (192): revocation sweeps read keys and stamp revoked_at only.
REVOKE INSERT, UPDATE, DELETE ON api_keys FROM bridgeleads_system;
GRANT SELECT ON api_keys TO bridgeleads_system;
GRANT UPDATE (revoked_at) ON api_keys TO bridgeleads_system;
-- webhook_* (196): fan-out, delivery and retention only. The system role never creates an
-- endpoint or an event (publish_webhook_event, 197, does), the app only manages its
-- own endpoints (above).
REVOKE ALL ON webhook_endpoints, webhook_events, webhook_deliveries, webhook_requests FROM bridgeleads_system;
GRANT SELECT ON webhook_endpoints, webhook_events, webhook_deliveries TO bridgeleads_system;
GRANT UPDATE (enabled, disabled_reason, failing_since) ON webhook_endpoints TO bridgeleads_system;
GRANT UPDATE (fanned_out_at) ON webhook_events TO bridgeleads_system;
GRANT DELETE ON webhook_events TO bridgeleads_system;
GRANT SELECT ON webhook_requests TO bridgeleads_system;
GRANT DELETE ON webhook_requests TO bridgeleads_system;  -- 200: 30-day expiry
GRANT INSERT, UPDATE (status, attempts, next_attempt_at, claimed_at, claim_token,
      last_status_code, last_error, delivered_at) ON webhook_deliveries TO bridgeleads_system;
-- pending_email_changes (111): the beat drainer SELECTs + UPDATEs the confirmed
-- rows' outbox state. Explicit because the ALL TABLES grant above does not cover
-- a table created after it ran. Nothing on user_avatars / user_sessions.
GRANT SELECT, UPDATE ON pending_email_changes TO bridgeleads_system;
-- skip_trace_cache: the daily Privacy Policy §7 retention sweep
-- (scheduler_helpers/retention.py) DELETEs rows past the reuse window, which hold
-- raw_response (the full Tracerfy payload). NULLing the PII columns on `results`
-- needs nothing new -- the ALL TABLES UPDATE above already covers it -- so this is
-- the only privilege the retention task adds.
GRANT DELETE ON skip_trace_cache TO bridgeleads_system;
-- pending_skip_trace_rows (O-D, owner 2026-10-01): the claim's lost-race withdrawal
-- (src/workers/skip_trace_claim.py, claim_skip_trace_rows) DELETEs, by its own
-- primary keys, rows it just INSERTed in the same uncommitted transaction whose
-- lead a concurrent writer settled or claimed. Without DELETE that statement raises
-- and rolls back the whole claim. It is the ONLY pending-row DELETE in src (pinned
-- by tests/test_worker_delete_grants.py); the table is billing evidence, so a new
-- delete site needs review, not just this grant.
GRANT DELETE ON pending_skip_trace_rows TO bridgeleads_system;
-- contact_lookup_action_events (101): append-only for the WORKER TOO. The
-- blanket GRANT ... ON ALL TABLES above hands bridgeleads_system UPDATE on
-- every table, this one included, which would let the process that writes
-- the billing-dispute history also rewrite it. History the writer can edit
-- is not evidence (Codex). Must stay AFTER that grant to converge.
REVOKE UPDATE ON contact_lookup_action_events FROM bridgeleads_system;

GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO bridgeleads_system;

-- ── Role 4: bridgeleads_purge — owner of the account-deletion functions (112) ──
-- NOLOGIN; nothing is a member of it. The ONLY way to act as it is to call one of
-- its SECURITY DEFINER functions, and the guard triggers check current_user =
-- 'bridgeleads_purge'. Migration 112 creates it (the functions need their owner
-- the moment they exist); this mirrors and re-verifies it. Must stay AFTER the
-- system ALL TABLES grant above: that grant hands the worker INSERT/UPDATE on the
-- deletion tables, which only the purge role may write.
DO $purge$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_purge'
               AND (rolcanlogin OR rolsuper OR rolbypassrls OR rolcreatedb
                    OR rolcreaterole OR rolinherit OR rolreplication)) THEN
        RAISE EXCEPTION 'bridgeleads_purge exists with attributes it must not have';
    END IF;
    -- Only the migration owner (trusted) may hold a membership, and none may SET or
    -- INHERIT the role. Mirrors migration 112.
    IF EXISTS (SELECT 1 FROM pg_roles r WHERE r.rolname = 'bridgeleads_purge') THEN
        IF EXISTS (SELECT 1 FROM pg_auth_members m
                   JOIN pg_roles pr ON pr.oid = m.roleid AND pr.rolname = 'bridgeleads_purge'
                   WHERE m.member <> current_user::regrole
                      OR m.set_option OR m.inherit_option) THEN
            RAISE EXCEPTION 'unexpected membership in bridgeleads_purge';
        END IF;
    END IF;
    IF to_regclass('public.account_deletions') IS NOT NULL THEN
        REVOKE ALL ON account_deletions, consumed_trial_emails FROM bridgeleads_system;
        -- The beat worker READS the deletion queue (114); every write is a definer
        -- function. Policy mirrored here so a role provisioned after 114 can see rows.
        GRANT SELECT ON account_deletions TO bridgeleads_system;
        DROP POLICY IF EXISTS account_deletions_system_select ON account_deletions;
        CREATE POLICY account_deletions_system_select ON account_deletions
            FOR SELECT TO bridgeleads_system USING (true);
        REVOKE ALL ON account_deletions, consumed_trial_emails FROM bridgeleads_app;
        GRANT SELECT ON account_deletions, consumed_trial_emails TO bridgeleads_app;
        -- consumed_trial_emails has no user_id (no GUC policy): without this the
        -- grant above sees zero rows. Mirrors migration 112, which skips it when the
        -- app role did not exist yet.
        DROP POLICY IF EXISTS consumed_trial_emails_app_select ON consumed_trial_emails;
        CREATE POLICY consumed_trial_emails_app_select ON consumed_trial_emails
            FOR SELECT TO bridgeleads_app USING (true);
        GRANT USAGE ON SCHEMA public TO bridgeleads_purge;
        GRANT SELECT (id, is_active, deletion_state) ON users TO bridgeleads_purge;
        GRANT UPDATE (deletion_state) ON users TO bridgeleads_purge;
        -- claim_account_deletion bumps the credential version (184).
        GRANT SELECT (credential_generation), UPDATE (credential_generation)
              ON users TO bridgeleads_purge;
        GRANT SELECT, INSERT, UPDATE ON account_deletions TO bridgeleads_purge;
        GRANT SELECT, INSERT ON consumed_trial_emails TO bridgeleads_purge;
        GRANT EXECUTE ON FUNCTION request_account_deletion(),
              restore_account_deletion() TO bridgeleads_app;
    END IF;
    -- Worker and beat wait on alembic_version before they start (116,
    -- scripts/wait_for_schema.py). A revision id is not sensitive.
    IF to_regclass('public.alembic_version') IS NOT NULL THEN
        GRANT SELECT ON alembic_version TO bridgeleads_system;
        DROP POLICY IF EXISTS alembic_version_system_select ON alembic_version;
        CREATE POLICY alembic_version_system_select ON alembic_version
            FOR SELECT TO bridgeleads_system USING (true);
    END IF;
    -- Purge (113): mirrors the migration's grants. Its role-targeted <table>_purge
    -- policies live in the migration only (apply_rls_cutover_policies.sql drops
    -- policies by name and never touches them).
    IF to_regproc('public.purge_account_data') IS NOT NULL THEN
        GRANT SELECT, DELETE ON user_sessions, user_avatars, pending_email_changes,
              password_history, mfa_backup_codes, mfa_break_glass_codes, notifications,
              property_list_membership, dialer_deliveries, batch_runs,
              job_logs, skip_trace_cache, pending_registrations TO bridgeleads_purge;
        GRANT SELECT, DELETE ON api_keys TO bridgeleads_purge;  -- 193
        GRANT SELECT, DELETE ON webhook_endpoints, webhook_events, webhook_requests TO bridgeleads_purge;  -- 196, 200
        GRANT SELECT ON results, pending_skip_trace_rows, skip_trace_queues, jobs,
              scraper_configs, scraper_batches, audit_events, delivered_records
              TO bridgeleads_purge;
        GRANT UPDATE (party_name, heirs, legal_description, mailing_address,
              enrichment_data, phone, phone_type, phone_dnc_flag, email, phones, emails,
              owner_state, absentee_owner, out_of_state_owner, last_trace_outcome,
              skip_trace_subject_hash, skip_trace_status) ON results TO bridgeleads_purge;
        GRANT UPDATE (first_name, last_name, mail_address, mail_city, mail_state, mail_zip,
              status) ON pending_skip_trace_rows TO bridgeleads_purge;
        GRANT UPDATE (download_url, error_message) ON skip_trace_queues TO bridgeleads_purge;
        GRANT UPDATE (export_key, error_message, idempotency_key) ON jobs TO bridgeleads_purge;
        GRANT UPDATE (name, fields, enrichment, schedule, deliver, doc_types,
              include_living_owner_tod, active, idempotency_key, request_fingerprint)
              ON scraper_configs TO bridgeleads_purge;
        GRANT UPDATE (name, fields, enrichment, schedule, deliver, delivery_mode, status,
              idempotency_key, request_fingerprint) ON scraper_batches TO bridgeleads_purge;
        GRANT UPDATE (detail) ON audit_events TO bridgeleads_purge;
        GRANT SELECT (email_hmac, trial_consumed_at) ON users TO bridgeleads_purge;
        GRANT UPDATE (is_active) ON users TO bridgeleads_purge;
        GRANT SELECT (is_admin, mfa_enabled, name, first_name, last_name, timezone,
              api_key_hash, mfa_secret_encrypted, referral_code, notification_prefs,
              verified_from_pending_id)
              ON users TO bridgeleads_purge;
        GRANT UPDATE (expires_at) ON consumed_trial_emails TO bridgeleads_purge;
        -- Only the beat worker drives the purge; every writer of a fenced table calls
        -- the fence's owner-state lookup.
        REVOKE ALL ON FUNCTION claim_account_deletion(interval),
              record_deletion_progress(uuid, uuid, text, text, text, text),
              purge_account_data(uuid, uuid, text[], integer),
              complete_account_deletion(uuid, uuid) FROM bridgeleads_app;
        GRANT EXECUTE ON FUNCTION claim_account_deletion(interval),
              record_deletion_progress(uuid, uuid, text, text, text, text),
              purge_account_data(uuid, uuid, text[], integer),
              complete_account_deletion(uuid, uuid) TO bridgeleads_system;
        GRANT EXECUTE ON FUNCTION account_deletion_owner_state(uuid, uuid, boolean),
              account_deletion_queue_tainted(integer, uuid)
              TO bridgeleads_app, bridgeleads_system;
    END IF;
    -- Account data export (115). The app inserts a pending row for itself and reads its
    -- own rows; the beat worker moves it. Nobody deletes (24-month request log). Must
    -- stay AFTER the system ALL TABLES grant, which would hand the worker INSERT.
    IF to_regclass('public.account_exports') IS NOT NULL THEN
        REVOKE ALL ON account_exports FROM bridgeleads_app, bridgeleads_system;
        GRANT SELECT ON account_exports TO bridgeleads_app;
        GRANT INSERT (user_id) ON account_exports TO bridgeleads_app;
        GRANT SELECT ON account_exports TO bridgeleads_system;
        GRANT UPDATE (status, claim_id, claimed_until, next_attempt_at, attempts,
              size_bytes, ready_at, expires_at, email_sent_at, email_attempts, last_error)
              ON account_exports TO bridgeleads_system;
        DROP POLICY IF EXISTS account_exports_system ON account_exports;
        CREATE POLICY account_exports_system ON account_exports
            FOR ALL TO bridgeleads_system USING (true) WITH CHECK (true);
    END IF;
    -- Legal acceptances (123): append-only evidence of Terms / Privacy acceptance. The
    -- app inserts its own rows (never accepted_at: the DB clock stamps it) and reads
    -- them; the worker only reads (account export). Nobody updates or deletes. Must stay
    -- AFTER the system ALL TABLES grant, which would hand the worker write access.
    IF to_regclass('public.legal_acceptances') IS NOT NULL THEN
        REVOKE ALL ON legal_acceptances FROM bridgeleads_app, bridgeleads_system;
        GRANT SELECT ON legal_acceptances TO bridgeleads_app;
        GRANT INSERT (user_id, document, version, flow) ON legal_acceptances
              TO bridgeleads_app;
        GRANT SELECT ON legal_acceptances TO bridgeleads_system;
        DROP POLICY IF EXISTS legal_acceptances_system ON legal_acceptances;
        CREATE POLICY legal_acceptances_system ON legal_acceptances
            FOR SELECT TO bridgeleads_system USING (true);
    END IF;
    -- Marketing email suppressions (124): addresses (by email_hmac) that opted out of
    -- commercial email. Not tenant data: the app inserts from the unsubscribe link
    -- (no session) and reads; the worker reads at send time. Nobody updates or
    -- deletes. Must stay AFTER the system ALL TABLES grant.
    IF to_regclass('public.marketing_email_suppressions') IS NOT NULL THEN
        REVOKE ALL ON marketing_email_suppressions FROM bridgeleads_app, bridgeleads_system;
        GRANT SELECT ON marketing_email_suppressions TO bridgeleads_app;
        GRANT INSERT (email_hmac, source) ON marketing_email_suppressions TO bridgeleads_app;
        GRANT SELECT ON marketing_email_suppressions TO bridgeleads_system;
        DROP POLICY IF EXISTS marketing_email_suppressions_app ON marketing_email_suppressions;
        CREATE POLICY marketing_email_suppressions_app ON marketing_email_suppressions
            FOR ALL TO bridgeleads_app USING (true) WITH CHECK (true);
        DROP POLICY IF EXISTS marketing_email_suppressions_system ON marketing_email_suppressions;
        CREATE POLICY marketing_email_suppressions_system ON marketing_email_suppressions
            FOR SELECT TO bridgeleads_system USING (true);
    END IF;
    -- Privacy requests and suppression (125, Phase 6 groundwork): NO runtime role
    -- holds anything yet; writers get column grants and policies when they ship
    -- (P7/P8). UUID keys, so no sequence privileges to take back. Must stay AFTER
    -- the system ALL TABLES grant, which would hand the worker read/write access.
    IF to_regclass('public.privacy_requests') IS NOT NULL THEN
        REVOKE ALL ON privacy_requests, privacy_request_payloads, privacy_request_events,
                      privacy_suppressions
            FROM PUBLIC, bridgeleads_app, bridgeleads_system;
        -- The same role list as migration 125 (tests/test_privacy_schema.py keeps
        -- the three in step); guarded, since not every cluster has these roles.
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
            REVOKE ALL ON privacy_requests, privacy_request_payloads,
                          privacy_request_events, privacy_suppressions FROM anon;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
            REVOKE ALL ON privacy_requests, privacy_request_payloads,
                          privacy_request_events, privacy_suppressions FROM authenticated;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
            REVOKE ALL ON privacy_requests, privacy_request_payloads,
                          privacy_request_events, privacy_suppressions FROM service_role;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_purge') THEN
            REVOKE ALL ON privacy_requests, privacy_request_payloads,
                          privacy_request_events, privacy_suppressions FROM bridgeleads_purge;
        END IF;
        -- Workers read rules ONLY through migration 129's definer function (never a
        -- table grant: RLS with no policy would hand them an empty, allow-all set).
        IF to_regprocedure('public.privacy_rule_rows()') IS NOT NULL THEN
            REVOKE ALL ON FUNCTION public.privacy_rule_rows() FROM PUBLIC, bridgeleads_app;
            GRANT EXECUTE ON FUNCTION public.privacy_rule_rows() TO bridgeleads_system;
        END IF;
        -- Operator releases of REVIEW matches (136): no runtime or API role holds the
        -- table (the ALL TABLES grant above would hand the worker write access); workers
        -- read it only through 136's definer reader, which the rule loader requires.
        IF to_regclass('public.privacy_review_releases') IS NOT NULL THEN
            REVOKE ALL ON privacy_review_releases FROM PUBLIC, bridgeleads_app,
                                                       bridgeleads_system;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
                REVOKE ALL ON privacy_review_releases FROM anon;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
                REVOKE ALL ON privacy_review_releases FROM authenticated;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
                REVOKE ALL ON privacy_review_releases FROM service_role;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_purge') THEN
                REVOKE ALL ON privacy_review_releases FROM bridgeleads_purge;
            END IF;
        END IF;
        IF to_regprocedure('public.privacy_review_release_rows()') IS NOT NULL THEN
            REVOKE ALL ON FUNCTION public.privacy_review_release_rows()
                FROM PUBLIC, bridgeleads_app;
            GRANT EXECUTE ON FUNCTION public.privacy_review_release_rows() TO bridgeleads_system;
        END IF;
        -- Web-form intake (137): no runtime role holds its tables; the API submits and
        -- confirms, and the worker sends the outbox, only through definer functions.
        IF to_regclass('public.privacy_email_outbox') IS NOT NULL THEN
            REVOKE ALL ON privacy_request_tokens, privacy_email_outbox
                FROM PUBLIC, bridgeleads_app, bridgeleads_system;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
                REVOKE ALL ON privacy_request_tokens, privacy_email_outbox FROM anon;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
                REVOKE ALL ON privacy_request_tokens, privacy_email_outbox FROM authenticated;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
                REVOKE ALL ON privacy_request_tokens, privacy_email_outbox FROM service_role;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_purge') THEN
                REVOKE ALL ON privacy_request_tokens, privacy_email_outbox FROM bridgeleads_purge;
            END IF;
            GRANT EXECUTE ON FUNCTION public.privacy_web_submit(text, text, text, text,
                boolean, timestamptz, text) TO bridgeleads_app;
            GRANT EXECUTE ON FUNCTION public.privacy_web_confirm(text) TO bridgeleads_app;
            GRANT EXECUTE ON FUNCTION public.privacy_outbox_claim(integer) TO bridgeleads_system;
            GRANT EXECUTE ON FUNCTION public.privacy_outbox_token(uuid, text, timestamptz)
                TO bridgeleads_system;
            GRANT EXECUTE ON FUNCTION public.privacy_outbox_sent(uuid) TO bridgeleads_system;
            GRANT EXECUTE ON FUNCTION public.privacy_outbox_failed(uuid, text)
                TO bridgeleads_system;
            GRANT EXECUTE ON FUNCTION public.privacy_tokens_purge() TO bridgeleads_system;
            GRANT EXECUTE ON FUNCTION public.privacy_requests_due(interval) TO bridgeleads_system;
        END IF;
        -- Retention (138): the worker purges through the function only; nobody holds the
        -- legal-hold table (operators write it through an owner-only function).
        IF to_regclass('public.privacy_legal_holds') IS NOT NULL THEN
            REVOKE ALL ON privacy_legal_holds FROM PUBLIC, bridgeleads_app, bridgeleads_system;
            GRANT EXECUTE ON FUNCTION public.privacy_retention_purge(integer)
                TO bridgeleads_system;
        END IF;
    END IF;
    -- California DROP ledger (139): nobody holds the tables (the ALL TABLES grant above
    -- would hand the worker read/write access to DROP identifiers); the worker records
    -- pulls and reads pending hashes only through 139's definer functions.
    IF to_regclass('public.drop_downloads') IS NOT NULL THEN
        REVOKE ALL ON drop_downloads, drop_identifiers
            FROM PUBLIC, bridgeleads_app, bridgeleads_system;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
            REVOKE ALL ON drop_downloads, drop_identifiers FROM anon;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
            REVOKE ALL ON drop_downloads, drop_identifiers FROM authenticated;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
            REVOKE ALL ON drop_downloads, drop_identifiers FROM service_role;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_purge') THEN
            REVOKE ALL ON drop_downloads, drop_identifiers FROM bridgeleads_purge;
        END IF;
        GRANT EXECUTE ON FUNCTION public.drop_begin_download(text, jsonb, jsonb, jsonb)
            TO bridgeleads_system;
        GRANT EXECUTE ON FUNCTION public.drop_add_identifiers(uuid, text, text[], text[])
            TO bridgeleads_system;
        GRANT EXECUTE ON FUNCTION public.drop_mark_removed(text, text[], text[])
            TO bridgeleads_system;
        GRANT EXECUTE ON FUNCTION public.drop_last_pull() TO bridgeleads_system;
        GRANT EXECUTE ON FUNCTION public.drop_pending_hashes(uuid, text, uuid, integer)
            TO bridgeleads_system;
    END IF;
    -- Job degradations (117): worker-only history of phases that failed on a DONE
    -- job, plus the skip-trace repair queue. Nobody deletes (rows go with their job);
    -- the app role reads nothing. Must stay AFTER the system ALL TABLES grant.
    IF to_regclass('public.job_degradations') IS NOT NULL THEN
        REVOKE ALL ON job_degradations FROM PUBLIC, bridgeleads_app, bridgeleads_system;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
            REVOKE ALL ON job_degradations FROM anon;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
            REVOKE ALL ON job_degradations FROM authenticated;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
            REVOKE ALL ON job_degradations FROM service_role;
        END IF;
        GRANT SELECT, INSERT ON job_degradations TO bridgeleads_system;
        GRANT UPDATE (repair_status, attempts, next_attempt_at, last_error_type)
              ON job_degradations TO bridgeleads_system;
        DROP POLICY IF EXISTS job_degradations_system ON job_degradations;
        CREATE POLICY job_degradations_system ON job_degradations
            FOR ALL TO bridgeleads_system USING (true) WITH CHECK (true);
    END IF;
    -- King parcel owners (118): one eRealProperty owner answer per parcel, shared by
    -- every account's leads (public record, no user_id). Worker-only; the app role
    -- reads nothing. Must stay AFTER the system ALL TABLES grant.
    IF to_regclass('public.king_parcel_owners') IS NOT NULL THEN
        REVOKE ALL ON king_parcel_owners FROM PUBLIC, bridgeleads_app, bridgeleads_system;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
            REVOKE ALL ON king_parcel_owners FROM anon;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
            REVOKE ALL ON king_parcel_owners FROM authenticated;
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
            REVOKE ALL ON king_parcel_owners FROM service_role;
        END IF;
        GRANT SELECT, INSERT, UPDATE ON king_parcel_owners TO bridgeleads_system;
        DROP POLICY IF EXISTS king_parcel_owners_system ON king_parcel_owners;
        CREATE POLICY king_parcel_owners_system ON king_parcel_owners
            FOR ALL TO bridgeleads_system USING (true) WITH CHECK (true);
    END IF;
    -- users CASCADEs into account_deletions: only the owner may delete/truncate it.
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
        REVOKE DELETE, TRUNCATE ON users FROM anon;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
        REVOKE DELETE, TRUNCATE ON users FROM authenticated;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
        REVOKE DELETE, TRUNCATE ON users FROM service_role;
    END IF;
END
$purge$;

-- ── Role 5: bridgeleads_watcher — the tax-summons watcher (migration 173) ───
-- The ONLY writer of what a county serves (tax_summons_observations) and of new copies
-- (tax_summons_versions INSERT): the Douglas summons watcher logs in as it, through its
-- own DSN (DATABASE_URL_WATCHER). Migration 173's triggers refuse those writes from any
-- other login whatever the grants, so the blanket system grant above cannot reopen them;
-- the grants and policies below are the second layer. Created only when -v watch_pw is
-- passed (the password is never rotated by a rerun); verified on EVERY run: no unsafe
-- attributes and no membership either way, so no runtime role can SET ROLE into it.
\if :{?watch_pw}
  SELECT NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_watcher') AS create_watch \gset
  \if :create_watch
    CREATE ROLE bridgeleads_watcher LOGIN PASSWORD :'watch_pw'
        NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS NOREPLICATION;
  \else
    \echo '>>> Role bridgeleads_watcher already exists — password NOT rotated (by design).'
  \endif
  ALTER ROLE bridgeleads_watcher LOGIN;  -- re-asserted like the system role; attributes verified below
\else
  \echo '>>> watch_pw not set: bridgeleads_watcher is not created (summons watcher writes stay refused).'
\endif
DO $watcher$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_watcher') THEN
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_watcher'
                   AND (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb OR rolreplication)) THEN
            RAISE EXCEPTION 'bridgeleads_watcher has attributes it must not have';
        END IF;
        IF EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid
                    WHERE r.rolname = 'bridgeleads_watcher') THEN
            RAISE EXCEPTION 'a role is a member of bridgeleads_watcher (it could act as the watcher)';
        END IF;
        IF EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member
                    WHERE r.rolname = 'bridgeleads_watcher') THEN
            RAISE EXCEPTION 'bridgeleads_watcher is a member of another role';
        END IF;
        GRANT USAGE ON SCHEMA public TO bridgeleads_watcher;
    END IF;
    -- Converge the review tables' matrix AFTER the blanket system grant above: the system
    -- role reviews (reads observations, updates versions, appends rows and events).
    IF to_regclass('public.tax_summons_observations') IS NOT NULL THEN
        REVOKE ALL ON tax_summons_versions, tax_summons_rows, tax_summons_events, tax_summons_observations FROM PUBLIC, bridgeleads_app, bridgeleads_system;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
                REVOKE ALL ON tax_summons_versions, tax_summons_rows, tax_summons_events, tax_summons_observations FROM anon;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
                REVOKE ALL ON tax_summons_versions, tax_summons_rows, tax_summons_events, tax_summons_observations FROM authenticated;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
                REVOKE ALL ON tax_summons_versions, tax_summons_rows, tax_summons_events, tax_summons_observations FROM service_role;
            END IF;
        GRANT SELECT, UPDATE ON tax_summons_versions TO bridgeleads_system;
        DROP POLICY IF EXISTS tax_summons_versions_system_all ON tax_summons_versions;
        DROP POLICY IF EXISTS tax_summons_versions_system_select ON tax_summons_versions;
        DROP POLICY IF EXISTS tax_summons_versions_system_insert ON tax_summons_versions;
        DROP POLICY IF EXISTS tax_summons_versions_system_update ON tax_summons_versions;
        DROP POLICY IF EXISTS tax_summons_versions_system_delete ON tax_summons_versions;
        CREATE POLICY tax_summons_versions_system_select ON tax_summons_versions FOR SELECT TO bridgeleads_system USING (true);
        CREATE POLICY tax_summons_versions_system_update ON tax_summons_versions FOR UPDATE TO bridgeleads_system USING (true) WITH CHECK (true);
        GRANT SELECT, INSERT ON tax_summons_rows TO bridgeleads_system;
        DROP POLICY IF EXISTS tax_summons_rows_system_all ON tax_summons_rows;
        DROP POLICY IF EXISTS tax_summons_rows_system_select ON tax_summons_rows;
        DROP POLICY IF EXISTS tax_summons_rows_system_insert ON tax_summons_rows;
        DROP POLICY IF EXISTS tax_summons_rows_system_update ON tax_summons_rows;
        DROP POLICY IF EXISTS tax_summons_rows_system_delete ON tax_summons_rows;
        CREATE POLICY tax_summons_rows_system_select ON tax_summons_rows FOR SELECT TO bridgeleads_system USING (true);
        CREATE POLICY tax_summons_rows_system_insert ON tax_summons_rows FOR INSERT TO bridgeleads_system WITH CHECK (true);
        GRANT SELECT, INSERT ON tax_summons_events TO bridgeleads_system;
        DROP POLICY IF EXISTS tax_summons_events_system_all ON tax_summons_events;
        DROP POLICY IF EXISTS tax_summons_events_system_select ON tax_summons_events;
        DROP POLICY IF EXISTS tax_summons_events_system_insert ON tax_summons_events;
        DROP POLICY IF EXISTS tax_summons_events_system_update ON tax_summons_events;
        DROP POLICY IF EXISTS tax_summons_events_system_delete ON tax_summons_events;
        CREATE POLICY tax_summons_events_system_select ON tax_summons_events FOR SELECT TO bridgeleads_system USING (true);
        CREATE POLICY tax_summons_events_system_insert ON tax_summons_events FOR INSERT TO bridgeleads_system WITH CHECK (true);
        GRANT SELECT ON tax_summons_observations TO bridgeleads_system;
        DROP POLICY IF EXISTS tax_summons_observations_system_all ON tax_summons_observations;
        DROP POLICY IF EXISTS tax_summons_observations_system_select ON tax_summons_observations;
        DROP POLICY IF EXISTS tax_summons_observations_system_insert ON tax_summons_observations;
        DROP POLICY IF EXISTS tax_summons_observations_system_update ON tax_summons_observations;
        DROP POLICY IF EXISTS tax_summons_observations_system_delete ON tax_summons_observations;
        CREATE POLICY tax_summons_observations_system_select ON tax_summons_observations FOR SELECT TO bridgeleads_system USING (true);
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_watcher') THEN
            REVOKE ALL ON tax_summons_versions FROM bridgeleads_watcher;
            GRANT SELECT, INSERT, UPDATE (last_checked_at) ON tax_summons_versions TO bridgeleads_watcher;
            DROP POLICY IF EXISTS tax_summons_versions_watcher_all ON tax_summons_versions;
            DROP POLICY IF EXISTS tax_summons_versions_watcher_select ON tax_summons_versions;
            DROP POLICY IF EXISTS tax_summons_versions_watcher_insert ON tax_summons_versions;
            DROP POLICY IF EXISTS tax_summons_versions_watcher_update ON tax_summons_versions;
            DROP POLICY IF EXISTS tax_summons_versions_watcher_delete ON tax_summons_versions;
            CREATE POLICY tax_summons_versions_watcher_select ON tax_summons_versions FOR SELECT TO bridgeleads_watcher USING (true);
            CREATE POLICY tax_summons_versions_watcher_insert ON tax_summons_versions FOR INSERT TO bridgeleads_watcher WITH CHECK (true);
            CREATE POLICY tax_summons_versions_watcher_update ON tax_summons_versions FOR UPDATE TO bridgeleads_watcher USING (true) WITH CHECK (true);
            REVOKE ALL ON tax_summons_observations FROM bridgeleads_watcher;
            GRANT SELECT, INSERT, UPDATE ON tax_summons_observations TO bridgeleads_watcher;
            DROP POLICY IF EXISTS tax_summons_observations_watcher_all ON tax_summons_observations;
            DROP POLICY IF EXISTS tax_summons_observations_watcher_select ON tax_summons_observations;
            DROP POLICY IF EXISTS tax_summons_observations_watcher_insert ON tax_summons_observations;
            DROP POLICY IF EXISTS tax_summons_observations_watcher_update ON tax_summons_observations;
            DROP POLICY IF EXISTS tax_summons_observations_watcher_delete ON tax_summons_observations;
            CREATE POLICY tax_summons_observations_watcher_select ON tax_summons_observations FOR SELECT TO bridgeleads_watcher USING (true);
            CREATE POLICY tax_summons_observations_watcher_insert ON tax_summons_observations FOR INSERT TO bridgeleads_watcher WITH CHECK (true);
            CREATE POLICY tax_summons_observations_watcher_update ON tax_summons_observations FOR UPDATE TO bridgeleads_watcher USING (true) WITH CHECK (true);
        END IF;
    END IF;
END
$watcher$;

-- ── Role 3: owner / migration role ──────────────────────────────────────────
-- The existing schema owner keeps DDL rights and is used ONLY by Alembic via
-- DATABASE_URL_MIGRATE (Phase 3). No new role here — do NOT grant DDL to
-- bridgeleads_app or bridgeleads_system.

-- ── DDL fail-fast: neither scoped role may CREATE in schema public ──────────
-- On PG15+ (Supabase) PUBLIC loses CREATE on schema public by default, so this
-- normally passes. If it fails, the fix is:
--   REVOKE CREATE ON SCHEMA public FROM PUBLIC;
-- (run separately — it affects every role, so it's an explicit decision).
-- The watcher too: the summons triggers resolve their tables through public.
SELECT has_schema_privilege('bridgeleads_app', 'public', 'CREATE')
    OR has_schema_privilege('bridgeleads_system', 'public', 'CREATE')
    OR (EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_watcher')
        AND has_schema_privilege('bridgeleads_watcher', 'public', 'CREATE')) AS can_ddl \gset
\if :can_ddl
  \echo '>>> ERROR: a scoped role can CREATE (DDL) in schema public. Aborting.'
  \echo '>>> Remedy: REVOKE CREATE ON SCHEMA public FROM PUBLIC; then rerun.'
  -- RAISE aborts the open transaction (auto-rollback) AND exits non-zero under
  -- ON_ERROR_STOP, unlike \quit which would exit 0 and hide the failure.
  DO $$ BEGIN RAISE EXCEPTION 'scoped role can CREATE in schema public; aborting provision'; END $$;
\endif

COMMIT;

-- ── Verification (informational — run after COMMIT) ─────────────────────────
-- Both roles must be rolsuper=f, rolbypassrls=f:
SELECT rolname, rolsuper, rolbypassrls, rolcreatedb, rolcreaterole
FROM pg_roles WHERE rolname LIKE 'bridgeleads_%';
-- bridgeleads_app DELETE rows: expect EXACTLY TWO (mfa_backup_codes — the H1
-- allowlisted exception; pending_registrations — verify drops sibling staging rows):
SELECT grantee, table_name, privilege_type
FROM information_schema.role_table_grants
WHERE grantee = 'bridgeleads_app' AND privilege_type = 'DELETE';
-- bridgeleads_app must have NO write on worker-only tables (expect zero rows):
SELECT grantee, table_name, privilege_type
FROM information_schema.role_table_grants
WHERE grantee = 'bridgeleads_app'
  AND privilege_type IN ('INSERT', 'UPDATE')
  AND table_name IN ('results', 'job_logs', 'delivered_records',
                     'skip_trace_cache', 'skip_trace_queues',
                     'pending_skip_trace_rows', 'skip_trace_meter_events');
