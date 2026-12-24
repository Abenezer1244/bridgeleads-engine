import uuid

from sqlalchemy import (
    DDL,
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Computed,
    Date,
    DateTime,
    FetchedValue,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    LargeBinary,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    event,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, relationship, validates

from src.config.constants import RUN_SCRAPE_TIME_LIMIT_S
from src.db.encrypted_types import (
    ContactLabel,
    EncryptedContactJSON,
    EncryptedContactString,
    EncryptedJSON,
    EncryptedString,
)

# src.utils.crypto.blind_index is imported LAZILY inside the @validates hook below
# (not at module top level) so that importing models — which alembic/env.py does
# for every command — does not pull in Settings via crypto.


class Base(DeclarativeBase):
    pass


# IMMUTABLE filing-date parser backing Result.date_recorded_parsed (migration 049).
# Registered as a before_create DDL (Postgres only) so create_all-based test DBs
# have the function the generated column references. MUST stay byte-identical to
# migration 049's _PARSE_FN. to_date is only STABLE (can't back a generated
# column — Codex P1); this make_date helper is IMMUTABLE and EXCEPTION-traps an
# invalid calendar date to NULL so one bad row can't break inserts.
_RESULT_PARSE_FILING_DATE_FN = DDL(
    r"""
CREATE OR REPLACE FUNCTION result_parse_filing_date(txt text)
RETURNS date
LANGUAGE plpgsql
IMMUTABLE
AS $func$
BEGIN
    IF txt IS NULL OR btrim(txt) !~ '^\d{1,2}/\d{1,2}/\d{4}$' THEN
        RETURN NULL;
    END IF;
    RETURN make_date(
        split_part(btrim(txt), '/', 3)::int,
        split_part(btrim(txt), '/', 1)::int,
        split_part(btrim(txt), '/', 2)::int
    );
EXCEPTION WHEN data_exception THEN
    RETURN NULL;
END;
$func$;
"""
)
event.listen(
    Base.metadata,
    "before_create",
    _RESULT_PARSE_FILING_DATE_FN.execute_if(dialect="postgresql"),
)


def _uuid():
    return str(uuid.uuid4())


class User(Base):
    __tablename__ = "users"
    __table_args__ = (
        # Migration 189, built CONCURRENTLY (alembic/env.py CONCURRENT_INDEXES).
        Index(
            "uq_users_verified_from_pending_id",
            "verified_from_pending_id",
            unique=True,
            postgresql_where=text("verified_from_pending_id IS NOT NULL"),
        ),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    # H3 (P5): encrypted at rest. Fernet is non-deterministic, so this column can
    # no longer carry an index or the unique constraint — equality lookups and
    # uniqueness move to email_hmac below. Display reads (user.email) decrypt
    # transparently via EncryptedString.
    email = Column(EncryptedString, nullable=False)
    # H3 blind index: deterministic HMAC of the normalized email (crypto.blind_index,
    # keyed by the dedicated stable BLIND_INDEX_KEY). The searchable lookup key now
    # that `email` is encrypted — equality lookups + uniqueness live here. NOT NULL
    # + UNIQUE (migration 053) after the P4 reconcile backfill populated every row.
    # Dual-written via @validates below so it can never drift from email.
    email_hmac = Column(String(64), nullable=False, unique=True)
    # First + last name (dashboard greeting uses first_name). Encrypted at rest
    # like email (user-provided identity PII); never indexed/unique. Nullable at
    # the DB level: legacy users created before the required-name gate have NULL
    # until they complete the gate; requiredness is enforced at the API layer
    # (UserRegister / ProfileUpdate) + the frontend profile-complete gate.
    first_name = Column(EncryptedString, nullable=True)
    last_name = Column(EncryptedString, nullable=True)
    # DEPRECATED single display name — superseded by first_name/last_name. Kept
    # (always NULL in prod) for a rollback window; drop in a later cleanup
    # migration. Do NOT read/write from new code.
    name = Column(EncryptedString, nullable=True)
    password_hash = Column(String(255), nullable=False)
    api_key_hash = Column(String(64), nullable=True, index=True)
    plan = Column(String(32), nullable=False, default="starter")
    records_used = Column(Integer, nullable=False, default=0)
    records_limit = Column(Integer, nullable=False, default=50)
    # H5 (full-SaaS review): track the start of the current
    # billing period so the daily reset task can detect a missed
    # month-boundary reset (Celery Beat downtime on the 1st) and
    # catch up on the next run instead of silently carrying last
    # month's records_used forward.
    # Migration 086: NOT NULL with a server_default of the current month start.
    # This column was nullable with NO default, and _create_real_user never set
    # it, so every new user was NULL — and the daily rollover's "IS NULL" arm
    # zeroed their records_used inside their own signup month. A server_default
    # alone is not enough (it does not stop an explicit NULL), hence NOT NULL.
    records_period_start = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("(date_trunc('month', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')"),
    )
    stripe_customer_id = Column(String(64), nullable=True)
    # Durable Stripe ENTITLEMENT (migration 077). stripe_customer_id only means
    # "has touched Stripe" (created at checkout START, not at payment) — it is NOT
    # an entitlement signal. These two record the authoritative paying state,
    # populated by the billing webhooks: subscription id + Stripe status where
    # "active"/"trialing"/"past_due" = entitled and "canceled"/None = not. Used by
    # expire_trials so a trial user who opened checkout but never paid is still
    # downgraded, while a real subscriber is protected.
    stripe_subscription_id = Column(String(64), nullable=True)
    subscription_status = Column(String(32), nullable=True)
    trial_ends_at = Column(DateTime(timezone=True), nullable=True)
    # ── Activation: did this person ever actually receive a leads CSV? ────────
    # (migration 090) Stamped by src/api/download_tracking.py when a download
    # endpoint hands over bytes: per-job, combined batch, or segment export. It
    # replaces `jobs.export_key IS NOT NULL`, which the worker sets when it marks
    # a job DONE and therefore answered "an export was produced", not "someone
    # downloaded it". NULL means unobserved, never "did not download": nothing
    # before migration 090 was measured, and the column is deliberately NOT
    # backfilled so the funnel cannot report an invented download.
    first_leads_downloaded_at = Column(DateTime(timezone=True), nullable=True)
    # Presentation only, and separate on purpose. Set by migration 090 for users
    # who already had a finished export at cutover, so their onboarding checklist
    # does not regress from 5/5 and re-nag them to download something they may
    # well have downloaded months ago. The funnel must NOT read this: it records
    # what we assume, whereas first_leads_downloaded_at records what we saw.
    onboarding_download_grandfathered = Column(
        Boolean, nullable=False, server_default="false", default=False
    )
    # ── Entitlement window (migration 088) ───────────────────────────────────
    # Record quota is metered over [quota_period_start, quota_period_end), a
    # window that is ALWAYS one month long however Stripe invoices — an annual
    # Pro subscriber gets twelve monthly windows, not 1,000 records for a year.
    # It replaces the calendar-month rule, under which a first-cycle subscriber
    # crossing the 1st could receive up to 2x their plan quota on one payment
    # and a converting trial user received nothing until the 1st.
    #
    # quota_anchor_at is the IMMUTABLE origin of the monthly grid: every
    # boundary is quota_anchor_at + k whole months, always added to the anchor
    # itself so a February clamp cannot compound (Jan 31 walks Feb 28, Mar 31,
    # Apr 30 — never Mar 28). It moves on exactly three events: the first
    # trial->paid conversion, a resubscribe after the previous entitlement
    # genuinely lapsed, and explicit admin action. Upgrades, downgrades,
    # cancellation, dunning and monthly<->annual switches never move it, which
    # is what makes upgrade- and resubscribe-farming worthless.
    #
    # All three are NOT NULL with a calendar-month server_default: migration 086
    # is the standing lesson that a nullable period column with no default lets
    # a rollover zero a brand-new user's counter inside their own signup month.
    # The arithmetic lives in src/api/quota_window.py and the matching
    # public.quota_* SQL functions — never re-derive it inline.
    quota_anchor_at = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("(date_trunc('month', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')"),
    )
    quota_period_start = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("(date_trunc('month', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')"),
    )
    quota_period_end = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text(
            "((date_trunc('month', NOW() AT TIME ZONE 'UTC') + interval '1 month') AT TIME ZONE 'UTC')"
        ),
    )
    # When paid access stops (Stripe cancel_at_period_end / cancel_at). NULL =
    # open-ended. The rollover refuses to open a window at or beyond it, so a
    # cancelling customer keeps what they paid for and not a month more.
    entitlement_ends_at = Column(DateTime(timezone=True), nullable=True)
    # End of the past_due dunning grace. Set on the FIRST invoice.payment_failed
    # and cleared on recovery. Until it passes the customer is served normally
    # (Stripe's own retries span days; freezing someone whose card succeeds on
    # retry 3 would be a self-inflicted outage); after it, the account freezes —
    # no new billable work AND no window advance, so an unpaid subscription
    # cannot quietly accrue a fresh bucket every month.
    entitlement_grace_ends_at = Column(DateTime(timezone=True), nullable=True)
    # The app trial has been used. PERMANENT — this is the anti-farming control,
    # not the window logic. trial_ends_at is CLEARED on conversion, so it cannot
    # answer "did this account ever trial"; only this column can.
    trial_consumed_at = Column(DateTime(timezone=True), nullable=True)
    # Idempotency key for the ONE-TIME trial->paid quota reset. The conversion
    # handler CASes on this being NULL, so a webhook replay — or a second event
    # describing the same conversion — cannot zero the counter twice.
    first_paid_at = Column(DateTime(timezone=True), nullable=True)
    # When the last paid entitlement genuinely lapsed. Gates the only branch
    # that mints a fresh window on resubscribe; cleared by that same branch, so
    # cancel-and-resubscribe inside a live entitlement mints nothing.
    paid_entitlement_ended_at = Column(DateTime(timezone=True), nullable=True)
    # A DOWNGRADE queued for the next entitlement boundary. Applying a lower cap
    # mid-window would strand a customer at (say) 3000/1000 on quota they had
    # already paid for, so the change is held here and applied by the rollover.
    pending_plan = Column(String(32), nullable=True)
    pending_records_limit = Column(Integer, nullable=True)
    # Sprint 4: skip-trace usage counter for bundled-quota + overage billing
    skip_trace_used_this_month = Column(Integer, nullable=False, default=0)
    # Migration 086: same treatment as records_period_start. The daily rollover
    # used to gate the skip-trace reset on records_period_start, so drift between
    # the two columns could reset metered skip-trace usage early or never.
    skip_trace_period_start = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("(date_trunc('month', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')"),
    )
    # Sprint 7.3: referral program — each user has a unique shareable
    # code; referred_by_user_id is set when they sign up via another
    # user's link; referral_credit_cents accumulates $20 per successful
    # conversion of a referred user to a paid plan.
    referral_code = Column(String(16), unique=True, nullable=True, index=True)
    # The pending_registrations row (the emailed link) this account was verified from
    # (migration 189): a retry of that link after an unseen success is told to sign in.
    verified_from_pending_id = Column(UUID(as_uuid=False), nullable=True)
    referred_by_user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    referral_credit_cents = Column(Integer, nullable=False, default=0)
    # Per-user email notification preferences (settings → Notifications).
    # Allowlisted boolean keys: job_completed, job_failed, new_records,
    # usage_alert, payment_failed. Empty dict = service defaults apply.
    notification_prefs = Column(JSON, nullable=False, default=dict, server_default="{}")
    # IANA zone id the user picked in Settings > Account (migration 111). Display
    # only: schedules stay UTC and nothing reads this to schedule. NULL = never set.
    timezone = Column(String(64), nullable=True)
    # Account deletion lifecycle (migration 112): NULL | pending | purging | deleted.
    # Read-only to the app: a trigger rejects any write that does not come from the
    # request/restore/purge functions (owned by the bridgeleads_purge role).
    deletion_state = Column(String(16), nullable=True)
    is_active = Column(Boolean, nullable=False, default=True)
    is_admin = Column(Boolean, nullable=False, default=False)
    # Logout-everywhere / password-reset / account-compromise revocation
    # timestamp. Any JWT issued at-or-before this moment is rejected by
    # get_current_user. Persisted in DB (not just Redis) so JWT
    # validation still has a durable source of truth when Upstash is
    # rate-limited or unreachable — see the Phase 0 Codex adversarial
    # review of the auth fail-closed posture.
    revoked_at = Column(DateTime(timezone=True), nullable=True)
    # Credential version (migration 183). Every revocation increments it in the
    # same transaction as the change it protects; every token carries the value it
    # was granted from (claim "cg") and is dead once they differ. Revocation by
    # version, not by clock: see src/api/auth.py token_generation.
    credential_generation = Column(BigInteger, nullable=False, default=0, server_default=text("0"))
    # MFA (H2): TOTP. mfa_secret_encrypted holds a Fernet token of the TOTP
    # secret (src/utils/crypto.py) — never the raw secret. Backup codes live in
    # the mfa_backup_codes table. mfa_enabled gates the login MFA challenge.
    mfa_enabled = Column(Boolean, nullable=False, default=False, server_default=text("false"))
    mfa_secret_encrypted = Column(Text, nullable=True)
    mfa_enrolled_at = Column(DateTime(timezone=True), nullable=True)
    # Highest TOTP 30s timestep counter already consumed at login (H2-P4). Login
    # advances it atomically so a code can't be replayed inside pyotp's ±1 window.
    mfa_last_totp_counter = Column(BigInteger, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    @validates("email")
    def _sync_email_hmac(self, _key, value):
        """Single choke point keeping email_hmac in lockstep with email.

        Fires on any Python-side set of `email` (User(email=...) or user.email =
        x), so a new or updated user always gets the matching blind index. Does
        NOT fire on ORM load from the DB, so a row's stored hash is preserved on
        read. This is the only place email_hmac is computed — it cannot drift.
        """
        from src.utils.crypto import blind_index
        self.email_hmac = blind_index(value) if value is not None else None
        return value

    scraper_configs = relationship("ScraperConfig", back_populates="user", cascade="all, delete-orphan")
    jobs = relationship("Job", back_populates="user", cascade="all, delete-orphan")


class PendingRegistration(Base):
    """A signup awaiting email verification (EMAIL_VERIFICATION_ENABLED flow).

    NOT a real account: storing unverified signups here instead of in `users`
    is what closes the account-squatting hole — an attacker cannot pre-create a
    real users row (with their own password/trial) for someone else's address.
    The real users row is created only when the emailed verification link is
    redeemed; unredeemed rows expire via `expires_at` and are purged.

    email / first_name / last_name are encrypted at rest exactly like users.* ;
    the searchable key is email_hmac (kept in lockstep with email via the
    @validates hook below, same as User). email_hmac is INDEXED but NOT unique on
    purpose: each registration attempt inserts its own row, so an attacker
    submitting a victim's address cannot overwrite the password on the victim's
    pending row (account pre-hijacking). First verification wins via
    UNIQUE(users.email_hmac); siblings are dropped at verify time.
    """
    __tablename__ = "pending_registrations"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    email = Column(EncryptedString, nullable=False)
    email_hmac = Column(String(64), nullable=False, index=True)
    # Nullable as of migration 076: the first/last name is collected at
    # /auth/verify-email (by the verifier), NOT at register, so an attacker-
    # initiated signup can't set a victim-verified account's display name. The
    # verified-register insert leaves these NULL; they are unused going forward
    # (a later migration may drop them once all instances stop referencing them).
    first_name = Column(EncryptedString, nullable=True)
    last_name = Column(EncryptedString, nullable=True)
    # No password column on purpose: the password is set at /auth/verify-email by
    # whoever proves email control, never carried from the unverified register
    # step (prevents account pre-hijacking). No referral column either — carrying
    # an attacker-supplied ref into a victim-verified account would enable
    # self-referral abuse; referral attribution is not supported in this flow.
    expires_at = Column(DateTime(timezone=True), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    # ─── Verification-email outbox (migration 075) ────────────────────────────
    # The row IS the outbox: a beat dispatcher sends the verification email and
    # records the outcome here, so a signup made while Redis (the Celery broker)
    # is down is drained and sent once Redis recovers — never lost on a
    # fire-and-forget enqueue. See the 075 migration for the full rationale.
    #   state: 'pending' -> 'sent' | 'suppressed' (rapid duplicate, NOT sent) |
    #          'failed' (permanent error after the attempt cap).
    #   verification_email_sent_at: provider-confirmed send time; only 'sent'
    #   rows set it, and only it counts toward the per-address bomb-guard window.
    email_dispatch_state = Column(String(16), nullable=False, server_default="pending")
    verification_email_sent_at = Column(DateTime(timezone=True), nullable=True)
    email_attempts = Column(Integer, nullable=False, server_default="0")
    next_email_attempt_at = Column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    @validates("email")
    def _sync_email_hmac(self, _key, value):
        """Keep email_hmac in lockstep with email (mirrors User._sync_email_hmac)."""
        from src.utils.crypto import blind_index
        self.email_hmac = blind_index(value) if value is not None else None
        return value


class LegalAcceptance(Base):
    """One accepted legal document (migration 123): append-only evidence that a
    person accepted a published Terms / Privacy version, and how.

    id and accepted_at have SERVER defaults only and must never be set here: the
    app role holds no INSERT on them, so accepted_at is always the database clock.
    Nobody holds UPDATE or DELETE; a re-acceptance is a new row.
    """
    __tablename__ = "legal_acceptances"

    id = Column(UUID(as_uuid=False), primary_key=True, server_default=text("gen_random_uuid()"))
    user_id = Column(UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"),
                     nullable=False)
    document = Column(String(16), nullable=False)    # 'terms' | 'privacy'
    version = Column(String(32), nullable=False)     # LEGAL_DOCUMENT_VERSIONS value
    flow = Column(String(16), nullable=False)        # 'register' | 'verify_email' | 'reaccept'
    accepted_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    __table_args__ = (
        UniqueConstraint("user_id", "document", "version",
                         name="uq_legal_acceptances_user_doc_version"),
    )


class MarketingEmailSuppression(Base):
    """An email address that opted out of commercial email (migration 124).

    Keyed by the address's email_hmac, not a user id, so the opt-out survives an
    account deletion and a re-registration, and never follows a user to a new
    address. Append-only: opted_out_at is the database clock and no role may
    update or delete a row.
    """
    __tablename__ = "marketing_email_suppressions"

    email_hmac = Column(String(64), primary_key=True)
    source = Column(String(16), nullable=False)  # 'link' | 'one_click' | 'support'
    opted_out_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


# ── Privacy requests and suppression (migration 125; Phase 6 groundwork) ─────────
# Schema only: no runtime role holds any privilege on these tables yet, and the
# database refuses any suppression state but 'pending' (the activation guard).
# Every table is append-only (UPDATE refused, BLD24); ids and timestamps are
# server defaults. Design: docs/legal/audit-2026-11/06-DESIGN-PRIVACY-REQUESTS-...md.

class PrivacyRequest(Base):
    """The immutable envelope of a privacy request from anyone, customer or not.
    No PII: the requester's email is only its blind index. Status is the latest
    PrivacyRequestEvent, never a column."""
    __tablename__ = "privacy_requests"

    id = Column(UUID(as_uuid=False), primary_key=True, server_default=text("gen_random_uuid()"))
    kind = Column(String(16), nullable=False)       # opt_out | delete | access | correct
    channel = Column(String(16), nullable=False)    # web | email | postal | drop
    received_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    deadline_at = Column(DateTime(timezone=True), nullable=False)
    requester_email_hmac = Column(String(64), nullable=True)


class PrivacyRequestPayload(Base):
    """The requester's contact and details, encrypted, kept apart from the envelope
    so a retention or erasure decision can delete them alone."""
    __tablename__ = "privacy_request_payloads"

    request_id = Column(UUID(as_uuid=False),
                        ForeignKey("privacy_requests.id", ondelete="CASCADE"), primary_key=True)
    contact_encrypted = Column(EncryptedString, nullable=False)
    details_encrypted = Column(EncryptedString, nullable=True)


class PrivacyRequestEvent(Base):
    """One step of a request's audit trail. Ordered by `seq` (unique per request);
    a writer takes max(seq) + 1 and a concurrent writer collides instead of both
    landing. actor_user_id is deliberately not a foreign key (the account purge
    must never touch this trail)."""
    __tablename__ = "privacy_request_events"

    id = Column(UUID(as_uuid=False), primary_key=True, server_default=text("gen_random_uuid()"))
    request_id = Column(UUID(as_uuid=False),
                        ForeignKey("privacy_requests.id", ondelete="CASCADE"), nullable=False)
    seq = Column(Integer, nullable=False)
    event_type = Column(String(24), nullable=False)
    verification_level = Column(String(32), nullable=True)
    decision_code = Column(String(32), nullable=True)   # set on 'decided' only
    deadline_at = Column(DateTime(timezone=True), nullable=True)  # set on 'extended' only
    actor = Column(String(16), nullable=False)          # system | operator
    actor_user_id = Column(UUID(as_uuid=False), nullable=True)  # operator only
    occurred_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    __table_args__ = (
        UniqueConstraint("request_id", "seq", name="uq_privacy_request_events_seq"),
    )


class PrivacySuppression(Base):
    """One row of a suppression rule: an anchor HMAC plus a required subject HMAC
    (src/privacy/keys.py) under one key and normalisation version. State changes
    are new rows with the same rule_id: pending -> active -> lifted. Written only
    through migration 136's operator functions (scripts/privacy_admin.py)."""
    __tablename__ = "privacy_suppressions"

    id = Column(UUID(as_uuid=False), primary_key=True, server_default=text("gen_random_uuid()"))
    rule_id = Column(UUID(as_uuid=False), nullable=False)
    request_id = Column(UUID(as_uuid=False),
                        ForeignKey("privacy_requests.id", ondelete="RESTRICT"), nullable=False)
    anchor_kind = Column(String(16), nullable=False)    # property | mailing | phone | email
    anchor_hmac = Column(String(64), nullable=False)
    subject_kind = Column(String(16), nullable=False)   # person | entity
    subject_hmac = Column(String(64), nullable=False)
    scope = Column(String(24), nullable=False)          # 'subject' only for now
    key_version = Column(String(8), nullable=False)
    normalization_version = Column(String(8), nullable=False)
    state = Column(String(16), nullable=False)          # pending | active | lifted
    actor_user_id = Column(UUID(as_uuid=False), nullable=True)  # the operator (136)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    __table_args__ = (
        UniqueConstraint("rule_id", "key_version", "normalization_version", "state",
                         name="uq_privacy_suppressions_rule_version_state"),
    )


class UserAvatar(Base):
    """The user's profile photo (migration 111): the SERVER re-encoded 256px WebP,
    never the uploaded bytes. Kept off `users` so ordinary user reads never load
    image data. Removal sets `image` to NULL (the app role has no DELETE).
    `version` is new on every upload, so a URL or cache keyed on it can never
    serve a replaced photo."""
    __tablename__ = "user_avatars"

    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    image = Column(LargeBinary, nullable=True)
    version = Column(String(32), nullable=False)
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class UserSession(Base):
    """One login session family (migration 111); `id` is the JWT `fam` claim.

    Lists the user's devices in Settings > Security. `revoked_at` is the durable
    revoke, checked at refresh: the Redis family marker is the fast path for
    access tokens but can be evicted, so the DB row is authoritative. Families
    minted before this table existed are adopted on their next refresh.
    `user_agent` is client-forwarded, display-only data (never trusted)."""
    __tablename__ = "user_sessions"

    id = Column(String(32), primary_key=True)
    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    user_agent = Column(String(256), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    last_seen_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    revoked_at = Column(DateTime(timezone=True), nullable=True)
    # The credential generation this family's tokens carry (migration 184); NULL for
    # a family recorded before then. Listing compares it with the user's current
    # generation instead of comparing clocks.
    credential_generation = Column(BigInteger, nullable=True)


class ApiKey(Base):
    """A named, scoped public API key (migration 192; src/api/public_keys.py).

    Works only on /api/v1, never on the dashboard routes (the legacy single key is
    users.api_key_hash). `key_id` is the public half of the token and the lookup key;
    `secret_hash` is an HMAC of the whole token under the server pepper version
    `pepper_version`, so the table alone cannot verify a guess. A key is dead once
    revoked, expired, or minted under an older `credential_generation` than the
    user's: every sign-out-everywhere, password change and deletion bumps it."""
    __tablename__ = "api_keys"

    id = Column(UUID(as_uuid=False), primary_key=True, default=lambda: str(uuid.uuid4()))
    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name = Column(String(64), nullable=False)
    key_id = Column(String(16), nullable=False, unique=True)
    secret_hash = Column(String(64), nullable=False)
    pepper_version = Column(String(8), nullable=False)
    scopes = Column(JSONB, nullable=False)
    credential_generation = Column(BigInteger, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    last_used_at = Column(DateTime(timezone=True), nullable=True)
    expires_at = Column(DateTime(timezone=True), nullable=True)
    revoked_at = Column(DateTime(timezone=True), nullable=True)



class WebhookEndpoint(Base):
    """Where an account wants its events sent (migration 196). The URL can carry a
    credential, so it is encrypted like the signing secrets; never log either."""
    __tablename__ = "webhook_endpoints"
    __table_args__ = (UniqueConstraint("id", "user_id", name="uq_webhook_endpoints_id_user"),)

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False,
    )
    url = Column(EncryptedString, nullable=False)
    description = Column(String(120), nullable=True)
    event_types = Column(JSONB, nullable=False)  # constants.WEBHOOK_EVENT_TYPES, never empty
    secret = Column(EncryptedString, nullable=False)
    # After a rotation, deliveries are signed with both until this expires.
    prev_secret = Column(EncryptedString, nullable=True)
    prev_secret_expires_at = Column(DateTime(timezone=True), nullable=True)
    # No Python default: it would join every INSERT, and the app role may not set it (199).
    enabled = Column(Boolean, nullable=False, server_default=text("true"))
    disabled_reason = Column(String(32), nullable=True)
    failing_since = Column(DateTime(timezone=True), nullable=True)  # cleared by a success
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class WebhookEvent(Base):
    """One thing that happened, recorded with it by publish_webhook_event() (migration
    197), never by application code. `data` is ids, counts and dates, and never changes:
    every attempt sends the same body."""
    __tablename__ = "webhook_events"
    __table_args__ = (
        UniqueConstraint("user_id", "type", "source_id", name="uq_webhook_events_source"),
        UniqueConstraint("id", "user_id", name="uq_webhook_events_id_user"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False,
    )
    type = Column(String(32), nullable=False)
    source_id = Column(UUID(as_uuid=False), nullable=False)  # the job or batch run
    data = Column(JSONB, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    fanned_out_at = Column(DateTime(timezone=True), nullable=True)


class WebhookDelivery(Base):
    """One event for one endpoint, with its retry state (migration 196)."""
    __tablename__ = "webhook_deliveries"
    __table_args__ = (
        UniqueConstraint("event_id", "endpoint_id", name="uq_webhook_deliveries_event_endpoint"),
        ForeignKeyConstraint(["event_id", "user_id"], ["webhook_events.id", "webhook_events.user_id"],
                             name="fk_webhook_deliveries_event", ondelete="CASCADE"),
        ForeignKeyConstraint(["endpoint_id", "user_id"],
                             ["webhook_endpoints.id", "webhook_endpoints.user_id"],
                             name="fk_webhook_deliveries_endpoint", ondelete="CASCADE"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False,
    )
    event_id = Column(UUID(as_uuid=False), nullable=False)
    endpoint_id = Column(UUID(as_uuid=False), nullable=False)
    # pending | sending (leased: claimed_at + claim_token) | delivered | exhausted | cancelled
    status = Column(String(16), nullable=False, default="pending", server_default="pending")
    attempts = Column(Integer, nullable=False, default=0, server_default="0")
    next_attempt_at = Column(DateTime(timezone=True), nullable=True, server_default=func.now())
    claimed_at = Column(DateTime(timezone=True), nullable=True)
    claim_token = Column(UUID(as_uuid=False), nullable=True)
    last_status_code = Column(Integer, nullable=True)
    last_error = Column(String(64), nullable=True)  # a short code, never the receiver's text
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    delivered_at = Column(DateTime(timezone=True), nullable=True)
    retried_at = Column(DateTime(timezone=True), nullable=True)  # its one manual retry (201)


class WebhookRequest(Base):
    """An Idempotency-Key an API client added an endpoint or rotated a secret with
    (migration 200). Outlives the endpoint, so a late retry never restores one."""
    __tablename__ = "webhook_requests"

    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), primary_key=True,
    )
    idempotency_key = Column(String(64), primary_key=True)
    fingerprint = Column(String(64), nullable=False)  # keyed: it covers the URL
    endpoint_id = Column(UUID(as_uuid=False), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class PendingEmailChange(Base):
    """A requested email change awaiting proof of the new address (migration 111).

    Every request inserts a NEW row and supersedes the user's previous pending one
    (status 'superseded'), never rewriting an address in place, so an older link
    can never confirm a newer address. A partial unique index allows at most one
    'pending' row per user. On confirmation the row becomes the outbox for the
    old-address security notice and the Stripe customer email sync
    (notice_state / stripe_state), drained by beat like pending_registrations.
    new_email / old_email are encrypted at rest; new_email_hmac is the blind index.
    """
    __tablename__ = "pending_email_changes"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    new_email = Column(EncryptedString, nullable=False)
    new_email_hmac = Column(String(64), nullable=False)
    old_email = Column(EncryptedString, nullable=True)
    status = Column(String(16), nullable=False, server_default="pending")
    expires_at = Column(DateTime(timezone=True), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    confirmed_at = Column(DateTime(timezone=True), nullable=True)
    notice_state = Column(String(16), nullable=True)
    stripe_state = Column(String(16), nullable=True)
    outbox_attempts = Column(Integer, nullable=False, server_default="0")
    next_outbox_attempt_at = Column(DateTime(timezone=True), nullable=True)

    @validates("new_email")
    def _sync_new_email_hmac(self, _key, value):
        """Keep new_email_hmac in lockstep with new_email (mirrors User)."""
        from src.utils.crypto import blind_index
        self.new_email_hmac = blind_index(value) if value is not None else None
        return value


class PasswordHistory(Base):
    """Stores recent password hashes to prevent reuse."""
    __tablename__ = "password_history"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    password_hash = Column(String(255), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class MfaBackupCode(Base):
    """One-time MFA backup codes (H2).

    Stored as keyed HMAC-SHA256 hex digests, never plaintext. Each code is
    consumed atomically (``used_at`` set under a row lock) so the same code
    can't be replayed or used concurrently. Codes are shown to the user exactly
    once, at enable time.
    """
    __tablename__ = "mfa_backup_codes"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    code_hash = Column(String(64), nullable=False)  # HMAC-SHA256 hex digest
    used_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class MfaBreakGlassCode(Base):
    """Operator-issued emergency MFA recovery codes (H2-P5 break-glass).

    SEPARATE from MfaBackupCode: these are generated by an operator
    (scripts/generate_break_glass.py), handed to the account holder out-of-band,
    and redeemed at /auth/login/break-glass when the authenticator is lost. A
    redemption is RECOVERY-ONLY and LOUD: it clears MFA, revokes every session +
    API key, and the resulting session can never satisfy admin MFA step-up.

    Stored as keyed HMAC-SHA256 hex digests (same scheme as MfaBackupCode),
    never plaintext. Consumed atomically (``used_at`` set in one conditional
    UPDATE) so a code is single-use. Tracks who issued it and why for audit.
    """
    __tablename__ = "mfa_break_glass_codes"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    code_hash = Column(String(64), nullable=False)  # HMAC-SHA256 hex digest
    # Groups a generated set so a single `generate` run can be audited/revoked together.
    batch_id = Column(UUID(as_uuid=False), nullable=False)
    created_by = Column(String(255), nullable=False)   # operator identity (coarse)
    created_reason = Column(String(500), nullable=True)  # why issued (coarse, capped)
    expires_at = Column(DateTime(timezone=True), nullable=True)
    used_at = Column(DateTime(timezone=True), nullable=True)
    used_ip = Column(String(64), nullable=True)
    used_user_agent = Column(String(500), nullable=True)
    revoked_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class ScraperConfig(Base):
    __tablename__ = "scraper_configs"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(255), nullable=False)
    county = Column(String(128), nullable=False)
    state = Column(String(2), nullable=False)
    record_type = Column(String(64), nullable=False)
    fields = Column(JSON, nullable=False, default=list)
    enrichment = Column(JSON, nullable=False, default=list)
    schedule = Column(JSON, nullable=False, default=dict)
    deliver = Column(JSON, nullable=False, default=dict)
    # Phase 2b: optional pre-foreclosure document-type selection (canonical
    # tokens, validated against the capability registry). NULL = legacy behavior
    # (today's full output); a non-empty list NARROWS to the chosen types.
    doc_types = Column(JSON, nullable=True)
    # Phase 3: customer toggle for LIVING-owner Transfer-on-Death deeds in probate.
    # Tri-state: NULL = legacy/grandfathered (include, but Phase 2 labels it);
    # False = new probate default (exclude living-owner TOD planning docs);
    # True = explicit opt-in (include). Enforced once at the worker chokepoint via
    # scrapers.probate.should_include_probate_row. NOT routed through doc_types
    # (that is recorder-side portal-token selection — a different mechanism).
    include_living_owner_tod = Column(Boolean, nullable=True)
    skip_trace_enabled = Column(Boolean, nullable=False, default=False)
    active = Column(Boolean, nullable=False, default=True)
    # Why a config is inactive. NULL = active or user-paused; 'entitlement' =
    # auto-paused by downgrade reconciliation (revived on re-upgrade). Distinct
    # from `active` so re-upgrade only revives what the system paused.
    paused_reason = Column(String(32), nullable=True)
    # Piece 2 (batch scrape, migration 050): NULL for ordinary single scrapes; set
    # when this config is a child of a batch (one child per county x record_type).
    # The PARENT batch owns delivery + schedule; child configs are created with
    # those suppressed. Tenant integrity is DB-enforced by a COMPOSITE FK
    # (batch_id, user_id) -> scraper_batches(id, user_id) in __table_args__ (Codex
    # P1) — a config can never point at another tenant's batch. MATCH SIMPLE: a
    # NULL batch_id (single scrape) skips the check. ondelete CASCADE, so NEVER
    # hard-delete a ScraperBatch (archive via status) — deleting it would cascade
    # to child configs + their jobs/results. The FK is what nulls/cascades, so the
    # column itself carries no inline ForeignKey.
    batch_id = Column(UUID(as_uuid=False), nullable=True, index=True)
    # Migration 194: POST /api/v1/scrapers repeat protection, as
    # scraper_batches.idempotency_key. request_fingerprint (sha256 of the normalized
    # request, taken at create and never recomputed from later edits) refuses a
    # different request reusing a key. NULL = created without one (the dashboard).
    idempotency_key = Column(String(64), nullable=True)
    request_fingerprint = Column(String(64), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    # PERF (migration 033): the get_results sibling lookup filters on
    # user_id + lower(county) + upper(state) + record_type, so this is an
    # expression index (a plain btree on county/state would not be used).
    __table_args__ = (
        Index(
            "ix_scraper_configs_user_county_state_type",
            "user_id",
            func.lower(county),
            func.upper(state),
            "record_type",
        ),
        # Migration 194, built CONCURRENTLY (alembic/env.py CONCURRENT_INDEXES).
        Index(
            "uq_scraper_configs_user_idempotency_key",
            "user_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        # Tenant-scoped composite FK (Codex P1): a child config's (batch_id,
        # user_id) must match a scraper_batches row owned by the SAME user.
        # MATCH SIMPLE => skipped when batch_id IS NULL (single scrapes).
        ForeignKeyConstraint(
            ["batch_id", "user_id"],
            ["scraper_batches.id", "scraper_batches.user_id"],
            ondelete="CASCADE",
            name="fk_scraper_configs_batch_tenant",
        ),
    )

    user = relationship("User", back_populates="scraper_configs")
    jobs = relationship("Job", back_populates="scraper_config", cascade="all, delete-orphan")


class ScraperBatch(Base):
    """Piece 2: a 'batch scrape' parent. Holds the SHARED fields/enrichment/
    schedule/deliver for N child scraper_configs (one per county x record_type),
    so children never drift. Single scrapes are unaffected (no batch row;
    ScraperConfig.batch_id stays NULL)."""

    __tablename__ = "scraper_batches"
    # UNIQUE(id, user_id) is what lets child configs / batch_runs reference this
    # batch via a tenant-scoped COMPOSITE FK (Codex P1). id is already unique (PK);
    # this composite-unique exists solely to be the FK target.
    __table_args__ = (
        UniqueConstraint("id", "user_id", name="uq_scraper_batches_id_user"),
        # Migration 187, built CONCURRENTLY (alembic/env.py CONCURRENT_INDEXES).
        Index(
            "uq_scraper_batches_user_idempotency_key",
            "user_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        # Delivery-mode allowlist at the DB layer (Codex P2): scraper_batches is
        # also written by tests/scheduler paths, so bad data must fail early —
        # API validation alone doesn't cover non-API writers.
        CheckConstraint(
            "delivery_mode IN ('overlaps_only', 'everything')",
            name="ck_scraper_batches_delivery_mode",
        ),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    name = Column(String(255), nullable=True)
    state = Column(String(2), nullable=False)
    # Shared config applied to every child (same shape as ScraperConfig's cols).
    fields = Column(JSON, nullable=False, default=list)
    enrichment = Column(JSON, nullable=False, default=list)
    schedule = Column(JSON, nullable=False, default=dict)
    deliver = Column(JSON, nullable=False, default=dict)
    # What the combined export/leads view contains. 'everything' = all deduped
    # leads (legacy behavior — existing batches are backfilled to this so a
    # recurring schedule never silently changes output on deploy). New batches
    # default to 'overlaps_only' at the API layer (BatchCreateRequest), NOT here:
    # the server_default exists for migration/back-compat safety only, and every
    # app writer must set the mode explicitly (Codex P1/P3).
    delivery_mode = Column(
        String(16), nullable=False, default="everything", server_default="everything"
    )
    status = Column(String(16), nullable=False, default="active")  # active | archived
    # Migration 187: POST /batches repeat protection, as jobs.idempotency_key. A
    # client retrying a create whose response was lost gets this batch back instead
    # of a second fan-out. request_fingerprint (sha256 of the request without the
    # key) refuses a different request reusing a key. NULL = created without one.
    idempotency_key = Column(String(64), nullable=True)
    request_fingerprint = Column(String(64), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class BatchRun(Base):
    """Piece 2: one execution of a batch. The API CREATEs the durable 'pending'
    intent (POST /batches) and READs run history on the RLS app session; every
    lifecycle UPDATE (running/done/partial/failed, CSV key, recovery) is
    WORKER/SYSTEM-only — under H1 the app role holds SELECT+INSERT and no
    UPDATE (mig 056 + scripts/apply_rls_cutover_policies.sql). The completion
    barrier flips status to done/partial once all child_job_ids are terminal,
    then the combined CSV is built (scoped to those job_ids) and delivered once."""

    __tablename__ = "batch_runs"
    # Tenant-scoped composite FK (Codex P1): a run's (batch_id, user_id) must match
    # a batch owned by the SAME user. batch_id carries no inline FK — the
    # constraint here owns it. user_id keeps a direct users FK for user-delete
    # cascade.
    __table_args__ = (
        ForeignKeyConstraint(
            ["batch_id", "user_id"],
            ["scraper_batches.id", "scraper_batches.user_id"],
            ondelete="CASCADE",
            name="fk_batch_runs_batch_tenant",
        ),
        # 2B (migration 052): 2A's UNIQUE(batch_id) became a PARTIAL unique — at
        # most one ACTIVE (pending/running) run per batch keeps the fan-out /
        # recovery race-safety, while scheduled batches accumulate terminal
        # history rows freely.
        Index(
            "uq_batch_runs_one_active",
            "batch_id",
            unique=True,
            postgresql_where=text("status IN ('pending', 'running')"),
        ),
        # Durable occurrence idempotency (2B, Codex P1): one run per (batch,
        # scheduled occurrence) even if the prior run finished inside the
        # scheduler's ±1-minute due window (active-run dedupe dies at terminal;
        # this unique does not). NULL scheduled_for = on-demand, exempt
        # (Postgres treats NULLs as distinct).
        UniqueConstraint("batch_id", "scheduled_for", name="uq_batch_runs_occurrence"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    batch_id = Column(UUID(as_uuid=False), nullable=False, index=True)
    user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    # pending -> running -> done | partial | failed | cancelled
    status = Column(String(16), nullable=False, default="pending")
    child_job_ids = Column(JSON, nullable=False, default=list)
    combined_export_key = Column(String(512), nullable=True)  # R2 key of the combined CSV
    # Migration 135: the combined CSV held an erased person; downloads render from the
    # database instead of R2.
    privacy_invalidated_at = Column(DateTime(timezone=True), nullable=True)
    excluded_no_date_count = Column(Integer, nullable=False, default=0)
    failed_children = Column(JSON, nullable=True)  # [{job_id, county, record_type, reason}]
    # At-most-once barrier claim (Codex P2): the completion sweep stamps this
    # before building/delivering the combined CSV so two workers can't double-fire.
    # Track A: claimed_at is now a LEASE (reclaimable after a TTL so a worker
    # hard-killed mid-finalize can't strand the run 'running' forever); claim_token
    # is the lease owner id so a finalize can verify it still holds the lease.
    claimed_at = Column(DateTime(timezone=True), nullable=True)
    claim_token = Column(String(36), nullable=True)
    # When the run went pending->running. The force-finalize backstop measures
    # stuck-time from HERE, not created_at, so a run that sat 'pending' a long
    # time (backed-up broker) isn't force-failed right after its children start.
    running_at = Column(DateTime(timezone=True), nullable=True)
    # Bounds re-dispatch / pending-child re-enqueue (Track A recovery sweep) so a
    # poisoned job or a down broker can't storm the queue forever.
    dispatch_attempts = Column(Integer, nullable=False, default=0)
    # At-most-once guard for the combined-CSV delivery email: the status-guarded
    # final write protects DB state, not the post-commit best-effort email. A CAS
    # on this column makes "only the winner delivers" durable across a re-finalize.
    delivery_started_at = Column(DateTime(timezone=True), nullable=True)
    # Honest delivery accounting, worker-written at finalize (RLS cutover: app
    # role has no UPDATE on batch_runs; the system session writes this).
    # {"leads_total", "overlaps_delivered", "singletons_suppressed",
    #  "unmatchable_no_parcel"} — the as-delivered snapshot for email/history.
    # Live reads (UI/download) recompute with the batch's CURRENT mode instead of
    # trusting this blob (Codex P2).
    delivery_counts = Column(JSON, nullable=True)
    # 2B: the schedule occurrence this run satisfies (minute-truncated due tick).
    # NULL = on-demand (POST /batches). Backed by uq_batch_runs_occurrence.
    scheduled_for = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    completed_at = Column(DateTime(timezone=True), nullable=True)


class AuditEvent(Base):
    """M7: durable security audit trail (migration 055).

    `audit_log()` (src/api/middleware/security.py) previously emitted file/console
    log lines only — lost on container restart and unqueryable. Each call now ALSO
    inserts a row here, best-effort in a background task (an audit-write failure
    must never fail the request; the log line remains the fallback).

    user_id is a RAW uuid with NO FK on purpose: audit rows must survive user
    deletion (an FK CASCADE would erase the trail; SET NULL would anonymize it).
    SYSTEM-written, not app-RLS-granted (mirror batch_runs) — the H1 RLS cutover
    must account for the writer role. No PII in `detail` by convention (callers
    pass ids/fingerprints only — e.g. email_fingerprint, never raw email).
    """

    __tablename__ = "audit_events"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    event = Column(String(64), nullable=False, index=True)
    user_id = Column(UUID(as_uuid=False), nullable=True, index=True)  # raw, no FK
    ip = Column(String(64), nullable=True)
    path = Column(String(256), nullable=True)
    detail = Column(String(512), nullable=True)
    created_at = Column(
        DateTime(timezone=True), server_default=func.now(), nullable=False, index=True
    )


class Notification(Base):
    """Phase 2b: per-user in-app notification feed (migration 065).

    SYSTEM-written (Celery workers via system_sync_session), APP-read (user-
    scoped endpoints via get_rls_db). Unlike AuditEvent, user_id IS an FK with
    ondelete=CASCADE so a deleted user's notifications are cleaned up. job_id is
    a plain ref (NO FK) so a notification survives job deletion; NULL for
    payment_failed. read_at NULL = unread. detail holds small display context
    only (no stack traces / PII)."""

    __tablename__ = "notifications"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
    )
    type = Column(String(32), nullable=False)
    job_id = Column(UUID(as_uuid=False), nullable=True)  # soft ref, no FK
    detail = Column(JSON, nullable=True)
    read_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class Job(Base):
    __tablename__ = "jobs"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    scraper_config_id = Column(UUID(as_uuid=False), ForeignKey("scraper_configs.id", ondelete="CASCADE"), nullable=False, index=True)
    status = Column(String(32), nullable=False, default="pending", index=True)
    # manual | scheduled | batch | test | api. Free-text on purpose (no CHECK, no enum):
    # adding a trigger needs no migration. The two halves of the set live apart:
    # the CLIENT may only send "manual" or "test" (JobCreate.valid_trigger in
    # src/api/schemas.py whitelists exactly those two), while SERVER code sets
    # "scheduled" (src/workers/scheduler_helpers/dispatch.py), "batch"
    # (src/workers/batch_tasks.py) and "api" (constants.API_TRIGGER, POST
    # /api/v1/scrapers/{id}/runs; such a run only scrapes, see the constant). Those five
    # are every value CURRENTLY WRITTEN
    # -- verified by grepping every trigger= literal. Rows already in the database
    # may carry retired values, so read this as "what the app emits today", NOT as
    # a safe assumption when querying historical jobs. Keep it in sync: it drifted
    # once and read "manual | scheduled | test" long after "batch" shipped (the
    # comment dates from 31157c1; "batch" arrived later in 25651ca).
    # There is deliberately NO "preview": the one-off preview path was REMOVED in
    # #128 (it persisted active=False configs that billed real records but never
    # appeared on the dashboard). tests/test_scraper_single_start_run.py locks that
    # out; do not add a preview trigger without reading that test first.
    trigger = Column(String(32), nullable=False, default="manual")
    # NOT NULL DEFAULT 0, which is why they cannot express UNKNOWN. Kept for the
    # existing API contract and for every reader written against them; the
    # migration-099 columns below are the ones that can say "not measured yet".
    # record_count in particular is NOT a scrape total: the done-CAS overwrites it
    # with the BILLED non-duplicate count (tasks.py), so a run that scraped 57 and
    # billed 2 ends up reading 2. Use records_found for "how much did we find".
    page_current = Column(Integer, nullable=False, default=0)
    page_total = Column(Integer, nullable=False, default=0)
    record_count = Column(Integer, nullable=False, default=0)
    export_key = Column(String(512), nullable=True)
    # Migration 135: the R2 export held an erased person; the object is deleted and
    # downloads render from the database (which excludes flagged rows).
    privacy_invalidated_at = Column(DateTime(timezone=True), nullable=True)
    error_message = Column(Text, nullable=True)
    retry_count = Column(Integer, nullable=False, default=0)
    date_from = Column(String(16), nullable=True)   # resolved MM/DD/YYYY
    date_to = Column(String(16), nullable=True)     # resolved MM/DD/YYYY
    started_at = Column(DateTime(timezone=True), nullable=True)
    finished_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    # Migration 061: liveness signal for the watchdog. run_scrape_job writes this
    # every ~60s from a background heartbeat thread while the job is active. The
    # watchdog re-queues an active job only once this is STALE (worker genuinely
    # gone), not merely old — so a long-but-healthy enrich is never falsely
    # re-queued. NULL = not yet beat / pre-deploy → watchdog falls back to the
    # conservative started_at cutoff.
    last_heartbeat_at = Column(DateTime(timezone=True), nullable=True)
    # Migration 099: progress OBSERVATIONS. Every one is nullable and NULL means
    # UNOBSERVED, independently of the others — the scrapers learn these facts at
    # different moments, so one shared "reporting has begun" flag would lie. Nothing
    # here may be coerced to 0 for display: 0 is a real, measured zero.
    #
    # stage is what the worker is doing right now, which `status` is too coarse to
    # say (`scraping` covered 401 silent seconds of the one run we traced). It is
    # free text like `trigger`; the set the app writes is JOB_STAGES in
    # src/config/constants.py. Stages repeat and are NOT a linear pipeline — the CSV
    # export runs before enrichment — so never derive "step N of M" from it.
    stage = Column(String(32), nullable=True)
    stage_started_at = Column(DateTime(timezone=True), nullable=True)
    # Raw records the scrape returned, unlike record_count above which becomes the
    # billed count. 0 = the county really returned nothing.
    records_found = Column(Integer, nullable=True)
    # Completed work units and the denominator, when one is known. units_total NULL
    # is the common case (most counties never learn a total) and is precisely why a
    # percentage must not be rendered for them. progress_unit names what a unit IS
    # so the UI never calls chunks "pages" (JOB_PROGRESS_UNITS).
    units_done = Column(Integer, nullable=True)
    units_total = Column(Integer, nullable=True)
    progress_unit = Column(String(16), nullable=True)
    # When a counter last MOVED. Distinct from last_heartbeat_at, which only proves
    # the worker process is alive: a wedged scrape beats happily while advancing
    # nothing.
    last_progress_at = Column(DateTime(timezone=True), nullable=True)
    # Earliest a backed-off transient retry may run. A NOT-BEFORE target, never a
    # promise — the watchdog's stranded-retry branch keys on created_at, so an old
    # job can be re-delivered ahead of this. Never present it as a countdown to a
    # guaranteed start.
    next_retry_at = Column(DateTime(timezone=True), nullable=True)
    # Migration 106: the run-count breakdown, frozen by the worker in the done-CAS from
    # the same statement that produces billed_count. The six partition records_found
    # (src/api/run_breakdown.py holds the rule). All NULL = no snapshot; the API then
    # reports the live breakdown. Never written after `done`.
    breakdown_dropped_before_save = Column(Integer, nullable=True)
    breakdown_no_address = Column(Integer, nullable=True)
    breakdown_same_run_merged = Column(Integer, nullable=True)
    breakdown_already_delivered = Column(Integer, nullable=True)
    breakdown_over_quota = Column(Integer, nullable=True)
    # Migration 121: code violations held back by lead qualification. NULL on a
    # snapshot frozen before 121, read as 0 (run_breakdown.breakdown_from_job).
    breakdown_not_qualified = Column(Integer, nullable=True)
    breakdown_new = Column(Integer, nullable=True)
    # Migration 126: rows withheld by a privacy suppression rule. NULL on a snapshot
    # frozen before 126, read as 0, the same rule as breakdown_not_qualified.
    breakdown_privacy_withheld = Column(Integer, nullable=True)
    # Migration 063: idempotent billing. billing_applied_at is the CAS gate —
    # only the attempt that flips it from NULL increments users.records_used, so a
    # watchdog re-run can't double-bill. billed_count = what was charged (stored,
    # not recomputed: no-dedup_hash billable rows aren't in delivered_records).
    billed_count = Column(Integer, nullable=False, server_default="0", default=0)
    billing_applied_at = Column(DateTime(timezone=True), nullable=True)
    # Migration 087: quota RESERVATION. The plan cap used to read remaining
    # quota and only charge it much later, in a different transaction, after the
    # export — so two concurrent jobs (or two children of one batch) could both
    # read the same remaining N and both deliver N. A lock cannot span that gap
    # because the cap block commits before the export runs. Instead the cap
    # CLAIMS the quota in the same atomic statement that computes it.
    # reserved_at is the CAS gate: only the attempt that flips it from NULL
    # reserves, so a watchdog re-run reuses the grant rather than taking a
    # second one. reserved_count is what was granted — the amount to hand back
    # if the job never bills. Billing then settles the DELTA
    # (billable_count - reserved_count), which reduces to the full charge for a
    # job that never reserved (reserved_count = 0).
    reserved_count = Column(Integer, nullable=False, server_default="0", default=0)
    reserved_at = Column(DateTime(timezone=True), nullable=True)
    # Which ENTITLEMENT WINDOW the reservation was charged to (migration 088),
    # stamped in the same statement as reserved_at.
    #
    # Settlement and release used to ask "is the reservation current?" by
    # comparing calendar MONTHS (date_trunc('month', reserved_at) against the
    # user's period). That is only accidentally right while every window starts
    # on the 1st. With a 20th anchor, a job reserving on the 19th and settling
    # on the 21st reads as the same month, so settlement nets its grant off a
    # counter the 20th's rollover had already zeroed — and the delivered records
    # end up charged to NOBODY. Comparing this column with
    # users.quota_period_start asks the real question instead.
    #
    # NULL = never reserved, or reserved before this deploy: those jobs keep the
    # reserved_count-based behaviour they started under, the same deploy seam
    # migration 087 used.
    quota_period_start = Column(DateTime(timezone=True), nullable=True)
    # Phase 5 (migration 039): set once the dialer-push sweep has handled this
    # job (after skip-trace settles). NULL = not yet evaluated; the sweep claims
    # only done jobs with a dialer_webhook_url whose skip-trace is settled and
    # this is NULL, so each job is pushed at most once.
    dialer_pushed_at = Column(DateTime(timezone=True), nullable=True)
    # Migration 079: durable occurrence idempotency for SCHEDULED single-config
    # dispatch (Codex P1). The scheduler's ±1-minute due window can fire adjacent
    # beat ticks and its active-run dedupe dies once a fast scrape reaches a
    # terminal status — so two ticks (or two beats) could both create a job for
    # the same occurrence. scheduled_for is the occurrence timestamp (UTC,
    # truncated to the run minute); a unique (scraper_config_id, scheduled_for)
    # makes the second insert a no-op at the DB. NULL = on-demand (manual / test /
    # POST /jobs / run-once), exempt because Postgres treats NULLs as distinct.
    # Mirrors BatchRun.scheduled_for + uq_batch_runs_occurrence.
    scheduled_for = Column(DateTime(timezone=True), nullable=True)
    # Migration 181: the client's idempotency key for POST /jobs. A create whose
    # response was lost can be retried with the same key and gets the original
    # job back instead of a second run (even after that run finished). Unique per
    # user (uq_jobs_user_idempotency_key, partial on NOT NULL). NULL = created
    # without one: scheduled and batch runs, and clients that send none.
    idempotency_key = Column(String(64), nullable=True)

    # PERF (migration 033): list_jobs filters user_id and orders by created_at.
    __table_args__ = (
        Index("ix_jobs_user_created", "user_id", "created_at"),
        # Migration 178: GET /jobs/completed-count, a per-account finished_at range.
        Index("ix_jobs_user_status_finished", "user_id", "status", "finished_at"),
        # Migration 182: /analytics/summary's first-productive-run lookup reads one
        # scraper's DONE runs in (created_at, id) order and stops at the first match.
        Index(
            "ix_jobs_user_config_done_created",
            "user_id", "scraper_config_id", "created_at", "id",
            postgresql_where=text("status = 'done'"),
        ),
        # UNIQUE(id, user_id) is what lets contact_lookup_actions reference a job
        # via a tenant-scoped COMPOSITE FK (migration 101, finding 16-1). id is
        # already unique (PK); this exists solely to be the FK target. Unlike the
        # index below it MUST be a constraint, because an FK cannot target a bare
        # index — 101 builds it CONCURRENTLY and then attaches it with
        # ADD CONSTRAINT ... USING INDEX so the exclusive lock is momentary.
        UniqueConstraint("id", "user_id", name="uq_jobs_id_user"),
        # Migration 079: unique INDEX (not a table constraint) so prod can build
        # it CREATE UNIQUE INDEX CONCURRENTLY without an ACCESS EXCLUSIVE lock on
        # the hot jobs table. ON CONFLICT DO NOTHING arbitrates against a unique
        # index the same as a constraint, and a unique index treats NULLs as
        # distinct, so NULL scheduled_for (manual/test/on-demand) stays exempt.
        Index(
            "uq_jobs_scheduled_occurrence",
            "scraper_config_id",
            "scheduled_for",
            unique=True,
        ),
        # Migration 191, CONCURRENTLY: fair scrape admission reads each waiting
        # account's newest started_at (admit_next_scrape).
        Index("ix_jobs_user_started", "user_id", "started_at"),
        # Migration 181, built CONCURRENTLY (alembic/env.py CONCURRENT_INDEXES).
        Index(
            "uq_jobs_user_idempotency_key",
            "user_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
    )

    user = relationship("User", back_populates="jobs")
    scraper_config = relationship("ScraperConfig", back_populates="jobs")
    results = relationship("Result", back_populates="job", cascade="all, delete-orphan")
    logs = relationship("JobLog", back_populates="job", cascade="all, delete-orphan")

    # A cancelled run whose worker had started keeps scraping until it notices the
    # cancel, and the dedup claims it writes meanwhile would freeze a new run's
    # leads as "already delivered". So the slot is held until the worker says it
    # has stopped (the exit acknowledgement NULLs last_heartbeat_at, see
    # _acknowledge_exit in src/workers/tasks_helpers/status.py) or until the
    # Celery hard time limit has provably killed it: this long after its
    # started_at. The slack covers the kill landing after the limit expires.
    # A fixed cooldown after the cancel (300 s) was audit #4 S4-02: nothing bounds
    # how long the worker takes to notice.
    RUN_SLOT_RELEASE_AFTER_S = RUN_SCRAPE_TIME_LIMIT_S + 120

    @classmethod
    def holds_run_slot(cls):
        """SQL condition: this job still occupies its scraper's single run slot.

        Active (migration 104's index enforces one), or cancelled after a worker
        claimed it and before that worker stopped. EVERY start path uses this
        (POST /jobs, the scheduler, the batch fan-out), so none can start a run the
        others would refuse (UX audit F-003).

        The age is judged by the database's now(), never a caller's clock:
        started_at is a database-clock stamp (claim_job_for_attempt), and comparing
        it with an app clock that runs fast would release a live attempt early."""
        from datetime import timedelta

        from sqlalchemy import and_, or_

        from src.config.constants import ACTIVE_STATUSES

        return or_(
            cls.status.in_(ACTIVE_STATUSES),
            and_(
                cls.status == "cancelled",
                cls.started_at.is_not(None),
                cls.last_heartbeat_at.is_not(None),
                cls.started_at > func.now() - timedelta(seconds=cls.RUN_SLOT_RELEASE_AFTER_S),
            ),
        )


class Result(Base):
    __tablename__ = "results"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    job_id = Column(UUID(as_uuid=False), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False, index=True)
    user_id = Column(UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    date_recorded = Column(String(32), nullable=True)
    # Migration 049: county filing date parsed to a real DATE for the
    # date-windowed overlap/combine query. DB-generated (regex-guarded to_date)
    # so existing + future rows materialize automatically; unparseable/empty =>
    # NULL (excluded from windows). Keep this expression IDENTICAL to migration
    # 049's. Read-only (generated) — never assigned by the app.
    date_recorded_parsed = Column(
        Date,
        # Generated via the IMMUTABLE result_parse_filing_date() helper (migration
        # 049; also created by the before_create event below for create_all tests).
        # to_date is only STABLE so it can't sit in a generated column (Codex P1);
        # the helper uses make_date + EXCEPTION-trap so a bad date row can't break
        # inserts. Computed => SQLAlchemy never INSERTs this (a generated column
        # rejects explicit writes).
        Computed("result_parse_filing_date(date_recorded)", persisted=True),
        nullable=True,
    )
    party_name = Column(String(512), nullable=True)
    heirs = Column(Text, nullable=True)
    legal_description = Column(Text, nullable=True)
    doc_type = Column(String(128), nullable=True)  # Phase 2a: which document produced this lead
    parcel_id = Column(String(64), nullable=True)
    property_address = Column(String(512), nullable=True)
    mailing_address = Column(String(512), nullable=True)
    enrichment_data = Column(JSON, nullable=True, default=dict)
    # Skip trace (Sprint 4, Tracerfy): populated asynchronously by the
    # skip-trace dispatcher + webhook ingest. Status transitions:
    # not_attempted → queued → submitted → hit | miss | errored.
    # H3: encrypted at rest (EncryptedString/EncryptedJSON over TEXT, migration
    # 046). Display-only PII — never a SQL filter/join/dedup key.
    # UX 3.8s1: the Contact variants store exactly the same bytes; their READ side
    # runs the one contact decoder (src/utils/contact_decode.py), so an unreadable
    # value reads as None instead of leaking ciphertext or failing the read.
    phone = Column(EncryptedContactString("phone"), nullable=True)
    phone_type = Column(ContactLabel(), nullable=True)  # Mobile | Landline | VoIP
    phone_dnc_flag = Column(Boolean, nullable=True)
    email = Column(EncryptedContactString("email"), nullable=True)
    # Multi-contact (up to 3). The scalar phone/email above stay the PRIMARY
    # (= phones[0]/emails[0]) for all existing consumers; these add the extras
    # for display. NULL = legacy/not-yet-traced; [] = traced, none found.
    phones = Column(EncryptedContactJSON("phones"), nullable=True)  # [{"number": str, "type": str|None}]
    emails = Column(EncryptedContactJSON("emails"), nullable=True)  # [str]
    skip_trace_status = Column(String(16), nullable=False, default="not_attempted")
    skip_trace_attempted_at = Column(DateTime(timezone=True), nullable=True)
    # Where a settled (hit/miss) answer came from (migration 097): 'lookup' = Tracerfy
    # answered for this row; 'reused' = copied from this account's earlier answer, no
    # lookup bought. NULL = never settled, or settled before 097 (unknown).
    skip_trace_source = Column(String(16), nullable=True)
    # WHICH OWNER a settled answer was bought for (migration 098): the v2
    # lookup_subject_key (account + address + trace type + exact names). The
    # duplicate-reuse passes join on dedup_hash = sha256(parcel|address), which
    # carries no owner name, so without this an heir's lead inherits the deceased
    # owner's phone. Recomputing the subject from party_name does NOT substitute
    # for this column: party_name is mutated by owner recovery after the fact, and
    # a recomputed source subject then reads as the CURRENT owner while the stored
    # phone still belongs to the previous one. Recorded when known, never
    # reconstructed. NULL = settled before 098 or never settled, and NULL fails
    # closed: it neither donates PII nor receives it.
    skip_trace_subject_hash = Column(String(64), nullable=True)
    # Migration 101 (finding 15-3): what actually happened to the last lookup
    # bought for this lead. `skip_trace_status='errored'` is ambiguous on its own
    # — tracerfy_ingest writes it BOTH for a never-submitted pre-submit rejection
    # and for work Tracerfy accepted and CHARGED us for but could not match — and
    # the distinguishing fact lives on the pending row, which the API role has no
    # grant to read. Quoting `errored` without this column would re-buy lookups
    # the customer has already paid for.
    #
    # 🛑 NOTHING WRITES THIS YET. The writers are eight live paid-state
    # transitions and they land in 1b-2, in the same transactions as the existing
    # state changes. Until then every row is NULL, and **NULL means UNKNOWN, never
    # `provider_rejected`**: a retry path that reads NULL as "safe to retry" would
    # buy a second lookup for work already charged.
    last_trace_outcome = Column(String(32), nullable=True)
    # Sprint 6.4: cross-job deduplication
    dedup_hash = Column(String(64), nullable=True, index=True)
    is_duplicate = Column(Boolean, nullable=False, default=False)
    # Migration 089: WHY this row was flagged duplicate, stamped at the moment
    # it is flagged. `delivered_records` cannot answer this later — it is a
    # CLAIM ledger (a row exists before the job finishes), it is MUTABLE (the
    # plan cap, upload failure and the stranded-claim script all delete claims,
    # after which a later job re-claims the hash), and 82% of production claims
    # already point at a purged jobs row. It is also unreadable from the request
    # path: bridgeleads_app holds no privilege on it, enforced by a hard-fail
    # verifier in provision_rls_roles.sql. So provenance lives here instead.
    #
    # duplicate_reason: 'prior_run' — an earlier run of this user's genuinely
    # delivered it; 'same_run' — the same-run sibling collapse
    # (collapse_same_run_siblings, and trustee_sale_finalize.py for Auction Leads)
    # flagged it so one property bills once, and it was NEVER previously
    # delivered. Copy must not call the second "already received".
    # 'superseded' — this row held the claim but was never delivered (no
    # address), and the LATER run named in duplicate_source_job_id took the claim
    # over and delivered the lead (transfer_undelivered_claims); hidden so the
    # property is never delivered twice. NULL on all three = classified before
    # 089; the API reports those as unattributed rather than guessing.
    #
    # No FK on duplicate_source_job_id, deliberately, matching
    # delivered_records.first_job_id: purging the source job must never cascade
    # into a live lead row. A dangling pointer degrades to "unattributed".
    duplicate_source_job_id = Column(UUID(as_uuid=False), nullable=True)
    duplicate_source_at = Column(DateTime(timezone=True), nullable=True)
    duplicate_reason = Column(String(16), nullable=True)
    raw_html_hash = Column(String(32), nullable=True, index=True)
    # Phase 3 (migration 037; re-keyed 2026-06-12): the post-enrichment OVERLAP
    # identity — parcel-primary + county/state-scoped (property_identity.
    # compute_property_key), the SAME key property_list_membership stores.
    # NULL for weak-identity rows. Lets the combine/overlap export join overlap
    # property_keys back to full Result rows. dedup_hash is the FROZEN legacy
    # parcel|address scheme (billing dedup) and deliberately DIFFERS — it cannot
    # serve this join.
    property_key = Column(String(64), nullable=True)
    # Migration 126 (Phase 6 privacy): the row is withheld because a person asked not
    # to be in the product. A dedicated flag, never a delivery_excluded_reason value,
    # so privacy and quota/qualification state cannot overwrite each other. Set
    # together (CHECK); privacy_suppression_id is the concrete versioned rule row
    # (privacy_suppressions.id). Every read rule in src/api/lead_actionability.py
    # refuses a flagged row. Writers: the enforcer sweep (P5) and activation (P7).
    privacy_suppressed_at = Column(DateTime(timezone=True), nullable=True)
    privacy_suppression_id = Column(
        UUID(as_uuid=False),
        ForeignKey("privacy_suppressions.id", ondelete="RESTRICT"),
        nullable=True,
    )
    # Migration 130: the rule generation (RuleSnapshot.generation) this row was last
    # authorized against; the enforcer sweep reads rows behind the current one.
    privacy_checked_gen = Column(BigInteger, nullable=False, server_default=text("0"))
    # Migration 135: when a deletion request's erasure blanked this row (D3 skeleton).
    privacy_erased_at = Column(DateTime(timezone=True), nullable=True)
    # Phase 4 (migration 038): structured tax-delinquency fields for amount/age
    # filtering. Populated SOURCE-GATED (King Socrata tax_delinquent only);
    # other counties' tax rows stay NULL and never match a filter. bill_year is
    # stored (stable); "months delinquent" is derived at query time from it.
    delinquent_amount = Column(Numeric(12, 2), nullable=True)
    delinquent_bill_year = Column(Integer, nullable=True)
    # Tier 0 (migration 057): owner-location flags derived from the property +
    # mailing addresses by src/utils/address_intel.compute_owner_flags. Tri-state
    # booleans — True/False/NULL(unknown); filter with IS TRUE, never truthiness.
    # property_state/owner_state = 2-letter states parsed from the two addresses.
    # Migration 085 (2026-09-02, "real data everywhere"): the SITUS location as
    # structured parts from a real source (the notice's "commonly known as" line,
    # the statewide parcel layer, a county row asserting mail goes to the property).
    # property_address stays the street-only, FROZEN dedup/billing key; these sit
    # beside it and are what compute_owner_flags reads, so absentee_owner can be a
    # real False and out_of_state_owner can be computed at all. property_state is
    # REPURPOSED from "parsed from the address" (always NULL) to this.
    property_city = Column(String(128), nullable=True)
    property_state = Column(String(2), nullable=True)
    property_zip = Column(String(10), nullable=True)
    owner_state = Column(String(2), nullable=True)
    absentee_owner = Column(Boolean, nullable=True)
    out_of_state_owner = Column(Boolean, nullable=True)
    # NTS Tier 1 (migration 059): trustee-sale auction data matched from nts_notices
    # (pre_foreclosure only). auction_date = urgency clock; default_amount = principal
    # owing. Descriptive fields (trustee/ts#/beneficiary) live in enrichment_data["nts"].
    # nts_notice_id is a plain ref to the source nts_notices row (not an enforced FK —
    # tenant→system-cache cross-RLS-domain).
    auction_date = Column(Date, nullable=True)
    default_amount = Column(Numeric(12, 2), nullable=True)
    nts_match_confidence = Column(Numeric(3, 2), nullable=True)
    nts_notice_id = Column(UUID(as_uuid=False), nullable=True)
    # Migration 062: within-job row identity for idempotent inserts. Computed in
    # the worker at insert from the SCRAPE-TIME source identity — the scraper's
    # raw_html_hash when set, else a SHA-256 over a canonical tuple (record_type,
    # parcel_id, date_recorded, doc_type, party_name, legal_description,
    # property_address). EXCLUDES enrichment_data + mailing_address so it can't
    # drift between a run and its re-run. The (job_id, source_fingerprint) partial
    # UNIQUE index (uq_results_job_fingerprint) lets a re-run insert the SAME rows
    # as ON CONFLICT no-ops instead of appending a duplicate copy. Distinct from
    # dedup_hash (FROZEN cross-job billing key) and property_key (overlap key):
    # one parcel with multiple distinct filings yields multiple results, each with
    # its own fingerprint. NULL on legacy rows (excluded from the partial index).
    source_fingerprint = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    # PERF (migration 033): get_results filters job_id + user_id, aggregates
    # by is_duplicate, and orders by (is_duplicate, created_at).
    # Phase 3 (migration 037): partial index for the intersection export join
    # (WHERE user_id = :uid AND property_key = ANY(:keys)); null keys never
    # queried, so the index excludes them.
    __table_args__ = (
        # UNIQUE(id, user_id) so contact_lookup_action_results can reference a
        # lead via a tenant-scoped COMPOSITE FK (migration 101, finding 16-1):
        # a verdict row can then never point at another account's lead.
        UniqueConstraint("id", "user_id", name="uq_results_id_user"),
        Index(
            "ix_results_job_user_dup_created",
            "job_id",
            "user_id",
            "is_duplicate",
            "created_at",
        ),
        Index(
            "ix_results_user_property_key",
            "user_id",
            "property_key",
            postgresql_where=text("property_key IS NOT NULL"),
        ),
        # Phase 4 (migration 038): per-job tax filters over non-null structured rows.
        Index(
            "ix_results_job_delinquent_amount",
            "job_id",
            "delinquent_amount",
            postgresql_where=text("delinquent_amount IS NOT NULL"),
        ),
        Index(
            "ix_results_job_delinquent_year",
            "job_id",
            "delinquent_bill_year",
            postgresql_where=text("delinquent_bill_year IS NOT NULL"),
        ),
        # NTS Tier 1 (migration 059): filter/sort upcoming auctions within a job.
        Index(
            "ix_results_job_auction_date",
            "job_id",
            "auction_date",
            postgresql_where=text("auction_date IS NOT NULL"),
        ),
        # Migration 062: idempotency key for re-runs. UNIQUE per (job_id,
        # source_fingerprint) so a re-scrape inserts the same rows as ON CONFLICT
        # no-ops. Partial (non-null) so legacy NULL-fingerprint rows are excluded.
        # PROD builds this CONCURRENTLY out-of-band (scripts/
        # create_result_fingerprint_index.sql); declared here so create_all (tests)
        # has the constraint the ON CONFLICT insert targets.
        Index(
            "uq_results_job_fingerprint",
            "job_id",
            "source_fingerprint",
            unique=True,
            postgresql_where=text("source_fingerprint IS NOT NULL"),
        ),
        # Migration 089: the results page groups a job's duplicates by the run
        # that first claimed them. Partial — only duplicate rows carry these
        # columns. Declared here so create_all (tests) has it; PROD builds it
        # CONCURRENTLY out-of-band (scripts/create_result_duplicate_source_index
        # .sql) because building it inside the migration would hold `results`
        # under ACCESS EXCLUSIVE for a full table scan.
        Index(
            "ix_results_duplicate_source",
            "job_id",
            "duplicate_source_job_id",
            postgresql_where=text("is_duplicate IS TRUE"),
        ),
    )

    job = relationship("Job", back_populates="results")


class DeliveredRecord(Base):
    """Append-only log of (user_id, dedup_hash, record_type) claims (Sprint 6.4).

    Unique on (user_id, dedup_hash, record_type) since migration 180 (each record type
    is its own lead; claim_scope) — the first successful INSERT for a given hash and
    type wins. Subsequent scrape runs that produce
    the same parcel_id + property_address hash get an ON CONFLICT and
    the worker flags the new Result as is_duplicate=true.

    Duplicates are still stored in `results` (so the UI can show
    "3 duplicate leads filtered this run" for transparency) but they
    do NOT count against the user's monthly records quota.
    """

    __tablename__ = "delivered_records"
    __table_args__ = (
        UniqueConstraint("user_id", "dedup_hash", "record_type",
                         name="uq_delivered_records_user_hash_type"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    dedup_hash = Column(String(64), nullable=False)
    first_result_id = Column(
        UUID(as_uuid=False),
        ForeignKey("results.id", ondelete="SET NULL"),
        nullable=True,
    )
    first_job_id = Column(UUID(as_uuid=False), nullable=True)
    # Migration 179/180: the record type this claim was made for ('*' = a legacy claim no
    # route could type, which blocks every type). Part of the claim's unique key.
    record_type = Column(String(64), nullable=False)
    parcel_id = Column(String(64), nullable=True)
    property_address = Column(String(512), nullable=True)
    first_delivered_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )


class PropertyListMembership(Base):
    """Phase 1: per-(user, record_type, property) rollup that powers Phase 3's
    cross-list overlap ("on both lists") as an indexed lookup instead of a
    self-join over results history.

    One row per (user_id, record_type, property_key). STRONG-IDENTITY ONLY:
    property_key is the post-enrichment parcel-primary, county/state-scoped key
    from property_identity.compute_property_key (re-keyed 2026-06-12); weak
    name/date rows are excluded.

    sighting_count is ADVISORY (cumulative scrape observations, not idempotent
    across job re-runs, never used for billing or correctness). Maintained by
    _upsert_property_membership in workers/tasks.py; pruned by purge_old_records.
    """

    __tablename__ = "property_list_membership"
    __table_args__ = (
        Index(
            "ix_property_list_membership_user_key",
            "user_id",
            "property_key",
        ),
    )

    user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        primary_key=True,
    )
    record_type = Column(String(64), primary_key=True)
    property_key = Column(String(64), primary_key=True)
    parcel_id = Column(String(64), nullable=True)
    property_address = Column(String(512), nullable=True)
    sighting_count = Column(Integer, nullable=False, default=1)
    first_seen_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    last_seen_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class CountyConnector(Base):
    __tablename__ = "county_connectors"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    county = Column(String(128), nullable=False, index=True)
    state = Column(String(2), nullable=False, index=True)
    record_types = Column(JSON, nullable=False, default=list)
    scraper_class = Column(String(255), nullable=False)
    # template | manual. 'template' picks a recorder-platform template from base_url;
    # 'manual' imports the allowlisted scraper_class. Enforced by
    # ck_county_connectors_scraper_mode (migration 109; the old name 'ai' is gone).
    scraper_mode = Column(String(16), nullable=False, default="template", server_default="template")
    render_mode = Column(String(16), nullable=False, default="playwright")  # playwright | static
    base_url = Column(String(512), nullable=False)
    gis_endpoint = Column(Text, nullable=True)  # Free ArcGIS REST API URL
    assessor_url = Column(Text, nullable=True)  # County assessor website (PACS enrichment)
    health_status = Column(String(16), nullable=False, default="unknown")  # healthy | degraded | down | unknown
    max_date_range_days = Column(Integer, nullable=True)  # null = unlimited, 30 = single-date portals
    last_checked = Column(DateTime(timezone=True), nullable=True)
    active = Column(Boolean, nullable=False, default=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    # PERF (migration 033): the public /scrapers/connectors picker filters
    # active + health_status and orders by state, county.
    __table_args__ = (
        Index(
            "ix_county_connectors_picker",
            "active",
            "health_status",
            "state",
            "county",
        ),
        CheckConstraint(
            "scraper_mode IN ('template', 'manual')",
            name="ck_county_connectors_scraper_mode",
        ),
    )


class JobLog(Base):
    __tablename__ = "job_logs"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    job_id = Column(UUID(as_uuid=False), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False, index=True)
    level = Column(String(16), nullable=False, default="info")  # info | success | warning | error
    message = Column(Text, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    job = relationship("Job", back_populates="logs")


class CountyRecord(Base):
    __tablename__ = "county_records"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    county = Column(String(64), nullable=False, index=True)
    state = Column(String(4), nullable=False, index=True)
    doc_type = Column(String(128), nullable=True)
    date_recorded = Column(String(32), nullable=True)
    party_name = Column(String(512), nullable=True)
    heirs = Column(Text, nullable=True)
    legal_description = Column(Text, nullable=True)
    parcel_id = Column(String(64), nullable=True)
    property_address = Column(String(512), nullable=True)
    mailing_address = Column(String(512), nullable=True)
    enrichment_data = Column(JSON, nullable=True, default=dict)
    record_hash = Column(String(32), nullable=False, unique=True, index=True)
    scraped_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    batch_date = Column(Date, server_default=func.current_date(), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


# ─── Sprint 4: Skip trace (Tracerfy) ─────────────────────────────────────────

class SkipTraceCache(Base):
    """90-day address-keyed cache.

    When a parcel appears in a new scrape, the dispatcher first checks this
    cache. If there's a hit less than 90 days old, the phone/email are copied
    directly to the Result row — no Tracerfy credit consumed.

    PER-TENANT AND PER-SUBJECT. Since migration 098 the key is a SHA-256 hash of
    (user_id, property address, city, state, trace_type, first name, last name) —
    see skip_trace.lookup_subject_key. It identifies WHOSE answer this is, not
    just where: the address-only key it replaced let a lead inherit the previous
    owner's phone inside the 90-day window, which probate made likely (the
    deceased owner is traced, an heir is scraped later). One tenant never reads
    PII another tenant paid Tracerfy to source (cross-tenant reuse decision,
    2026-06-10); a tenant re-scraping its OWN lead, same owner, still hits its own
    cache. Case and whitespace collapse; punctuation does NOT, so a unit number
    stays part of the address. Rows written before 098 use the legacy key and are
    inert: nothing reads them.

    This docstring previously described the key as address-only, which is how it
    was built originally. A duplicate-scope audit (2026-09-08) read it, believed
    the cache was global, and had to be corrected by review — an out-of-date
    comment on a tenant boundary is worse than no comment.
    """

    __tablename__ = "skip_trace_cache"

    address_hash = Column(String(64), primary_key=True)
    # H3: encrypted at rest (migration 046). address_hash stays plaintext — it is
    # a non-PII SHA-256 cache key, not the address itself.
    phone = Column(EncryptedString, nullable=True)
    phone_type = Column(String(16), nullable=True)
    phone_dnc_flag = Column(Boolean, nullable=True)
    email = Column(EncryptedString, nullable=True)
    # Multi-contact cache (up to 3), mirrors Result.phones/emails so a cache-hit
    # also populates the extras. NULL for pre-existing cache rows.
    phones = Column(EncryptedJSON, nullable=True)  # [{"number": str, "type": str|None}]
    emails = Column(EncryptedJSON, nullable=True)  # [str]
    # Full Tracerfy provider payload — contains all phones/emails, so encrypted.
    raw_response = Column(EncryptedJSON, nullable=True)
    fetched_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        index=True,
    )


class SkipTraceQueue(Base):
    """One row per Tracerfy batch submission.

    Correlates Tracerfy's `queue_id` (integer) back to the BridgeLeads
    job that enqueued the rows, so the webhook receiver can find the
    right records when Tracerfy POSTs the completion payload.
    """

    __tablename__ = "skip_trace_queues"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    tracerfy_queue_id = Column(Integer, nullable=False, unique=True)
    job_id = Column(
        UUID(as_uuid=False),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
    )
    trace_type = Column(String(16), nullable=False, default="normal")  # normal | advanced
    status = Column(String(16), nullable=False, default="pending", index=True)
    # pending | completed | errored
    rows_uploaded = Column(Integer, nullable=False, default=0)
    # How many rows the batch's POST carried (migration 110), written with this row
    # by _persist_submission. Billing bills `unmatched` rows only when the provider
    # uploaded at least this many: comparing against the rows STAMPED with the queue
    # id instead misses a row that was sent but never stamped (partial bookkeeping).
    # NULL = recorded before 110; never backfilled, read as "not proven".
    rows_sent = Column(Integer, nullable=True)
    # The decision billing MADE for this queue's `unmatched` rows (migration 110),
    # written once in the ingest transaction that bills. The contact-lookup
    # reconciler reads it instead of recomputing the rule, so an action states what
    # billing did. NULL = billing has not run on this queue, or ran before O-C.
    unmatched_billed = Column(Boolean, nullable=True)
    credits_deducted = Column(Integer, nullable=False, default=0)
    # H3 residual (migration 054): the Tracerfy-signed CSV link targets traced
    # PII, so it is encrypted at rest. Migration 054 NULLs expired links and
    # encrypts the rest in the same deploy (strict mode tolerates no plaintext).
    download_url = Column(EncryptedString, nullable=True)
    error_message = Column(Text, nullable=True)
    submitted_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    # When the PROVIDER received this batch (migration 093), and the only
    # timestamp here that overage may be billed against.
    #
    # `submitted_at` above looks like it should serve and does not:
    # _persist_submission also runs on the reconciler's ADOPTION path, where it
    # inserts the row for the first time with `now`, so for an adopted queue it
    # is the adoption clock — days after the work. `completed_at` is set by the
    # ingest worker in the same transaction that bills, so it reads as provider
    # settlement and is really our own clock.
    #
    # This one is written once, from Tracerfy's own `created_at` where the
    # response carries it, otherwise the moment we finished the POST — and on
    # the adoption path from Tracerfy's value ONLY, staying NULL when there is
    # none. Every accepted value is therefore at or before the lookups: a LOWER
    # bound, which can only push usage out of a billable window and never into
    # one. NULL means "no time we can defend"; assert_billable refuses it and
    # the row goes to a human.
    provider_submitted_at = Column(DateTime(timezone=True), nullable=True)


class PendingSkipTraceRow(Base):
    """Work queue for the skip-trace dispatcher.

    Scrape jobs insert rows here during enrichment; the dispatcher
    (Celery Beat, every 5 min) drains the queue, groups by trace_type,
    and submits up to 2 batch POSTs per tick to stay under Tracerfy's
    10-POSTs-per-5-min rate limit.
    """

    __tablename__ = "pending_skip_trace_rows"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    job_id = Column(
        UUID(as_uuid=False),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    result_id = Column(
        UUID(as_uuid=False),
        ForeignKey("results.id", ondelete="CASCADE"),
        nullable=False,
    )
    user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
    )
    property_address = Column(String(512), nullable=False)
    city = Column(String(128), nullable=True)
    state = Column(String(2), nullable=True)
    zip = Column(String(16), nullable=True)
    first_name = Column(String(128), nullable=True)
    last_name = Column(String(128), nullable=True)
    mail_address = Column(String(512), nullable=True)
    mail_city = Column(String(128), nullable=True)
    mail_state = Column(String(2), nullable=True)
    mail_zip = Column(String(16), nullable=True)
    trace_type = Column(String(16), nullable=False, default="normal")
    status = Column(String(16), nullable=False, default="queued", index=True)
    # queued | submitting | submitted | completed | unmatched | errored | cancelled | reused
    # | quarantined (Phase 6 P4d: answered, withheld by a privacy rule, never billed)
    # (cancelled: never sent; the job failed or the lead will not be delivered)
    tracerfy_queue_id = Column(Integer, nullable=True, index=True)
    enqueued_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    submitted_at = Column(DateTime(timezone=True), nullable=True)

    # Migration 101 (finding 16-2): which contact-lookup action bought this row.
    # NULL for the scrape path, so a concurrent scrape is never counted as an
    # action's work. Not decorative: a Tracerfy batch spans tenants and actions
    # and SkipTraceQueue stores only the FIRST row's tenant/job metadata, so
    # ingest rebuilds attribution from these rows. Without it a hit, miss,
    # unmatched, reuse or release cannot be tied back to the action that paid.
    # Migration 107 adds the composite FK (action_id, user_id) -> the action's
    # (id, user_id), declared in __table_args__: a row can never name another
    # tenant's action. ON DELETE NO ACTION: this row is billing evidence and must
    # outlive nothing but its own job/user cascade.
    action_id = Column(UUID(as_uuid=False), nullable=True)

    # PERF (migration 033): the skip-trace dispatcher drains the queue by
    # filtering status + trace_type and ordering by enqueued_at.
    __table_args__ = (
        Index(
            "ix_pending_skip_trace_dispatch",
            "status",
            "trace_type",
            "enqueued_at",
        ),
        Index("ix_pending_skip_trace_action", "action_id", "user_id"),
        ForeignKeyConstraint(
            ["action_id", "user_id"],
            ["contact_lookup_actions.id", "contact_lookup_actions.user_id"],
            name="fk_pending_skip_trace_action_tenant",
        ),
        # Migration 102. The daily credit cap weighs a row by its type, so only
        # known types may exist; a trigger there also refuses a type change on a
        # SPENT row. The partial index serves the cap's rolling-window spent
        # query, and is built CONCURRENTLY by 102 (listed in alembic/env.py
        # CONCURRENT_INDEXES, so autogenerate never proposes a blocking build).
        CheckConstraint(
            "trace_type IN ('normal', 'advanced')",
            name="ck_pending_skip_trace_rows_trace_type",
        ),
        Index(
            "ix_pending_skip_trace_spent",
            "submitted_at",
            postgresql_include=["user_id", "trace_type"],
            postgresql_where=text("submitted_at IS NOT NULL"),
        ),
        # Migration 103: the refill's per-account keyset frontier. trace_type
        # leads so account discovery for one type skips across user_id; then
        # each account's queued rows in (enqueued_at, id) order. Built
        # CONCURRENTLY by 103 (and listed in CONCURRENT_INDEXES).
        Index(
            "ix_pending_skip_trace_queued_frontier",
            "trace_type",
            "user_id",
            "enqueued_at",
            "id",
            postgresql_where=text("status = 'queued'"),
        ),
        # Migration 105: when a binding cap lets an account look up again. Each
        # paused account's oldest spent rows in submitted_at order, so the
        # pause-state walk stops at its threshold instead of totalling the window
        # per account (102 leads on submitted_at and cannot seek to an account).
        # Built CONCURRENTLY by 105 (and listed in CONCURRENT_INDEXES).
        Index(
            "ix_pending_skip_trace_account_spent",
            "user_id",
            "submitted_at",
            postgresql_include=["trace_type"],
            postgresql_where=text("submitted_at IS NOT NULL"),
        ),
    )


class SkipTraceMeterEvent(Base):
    """Transactional outbox for Stripe skip-trace MeterEvents.

    REDTEAM (Codex convergence — meter outbox): the Tracerfy ingest worker
    advances each user's skip_trace_used_this_month counter AND flips the
    SkipTraceQueue to "completed" in ONE committed transaction — that
    completed-status flip is the ingest replay-idempotency anchor, so a
    replay no-ops and the counter can never re-advance. The Stripe MeterEvent,
    however, used to be fired AFTER that commit via a fire-and-forget Celery
    enqueue whose inner Stripe call swallowed every exception (so transient
    Stripe failures were never retried) and whose enqueue was best-effort (so
    a broker-down-at-enqueue lost the event with no record to recover from).
    Either path left usage advanced locally but never billed — permanent
    under-billing with no recovery anchor.

    The fix is a durable outbox: report_usage_from_webhook INSERTs one row
    here per billable user inside the SAME transaction that advances the
    counter and flips the queue status, so the intent-to-bill is committed
    atomically with the usage it represents. A row stays with
    reported_at = NULL until report_skip_trace_meter_event successfully fires
    the Stripe MeterEvent and stamps reported_at. The inline post-commit
    enqueue is the fast path; the flush_skip_trace_meter_outbox beat task
    sweeps any rows whose enqueue was lost (broker down / worker crash).

    Idempotency: UNIQUE(tracerfy_queue_id, user_id) + ON CONFLICT DO NOTHING
    means re-running report_usage_from_webhook can never duplicate outbox
    rows, and the Stripe identifier is a stable (queue_id, user_id) string so
    retries and beat-recovery never double-bill.

    System table: written only by workers via system_sync_session() — like
    skip_trace_queues / county_records it carries NO user RLS policy.
    """

    __tablename__ = "skip_trace_meter_events"
    __table_args__ = (
        UniqueConstraint(
            "tracerfy_queue_id",
            "user_id",
            name="uq_skip_trace_meter_events_queue_user",
        ),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    tracerfy_queue_id = Column(Integer, nullable=False, index=True)
    user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
    )
    billable_units = Column(Integer, nullable=False)
    stripe_customer_id = Column(String(255), nullable=True)
    plan = Column(String(32), nullable=True)
    created_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    # NULL until the Stripe MeterEvent is durably reported; the partial index
    # in migration 026 makes the "unreported" sweep cheap.
    #
    # NOT a billing fact. report_skip_trace_meter_event stamps this after the
    # try/except — the _StripeNotConfiguredError branch included — so it can be
    # set when no MeterEvent was ever sent, and Stripe accepting an event is not
    # the same as an invoice charging for it. `disposition` is the state; this
    # stays a timestamp of "we made the call".
    reported_at = Column(DateTime(timezone=True), nullable=True)

    # The actual state of this row (migration 092). Only 'pending' is eligible
    # for the sweep:
    #   pending             not yet decided; may be reported when eligible
    #   reported            a MeterEvent was accepted by Stripe
    #   non_billable        deliberately not billable, reason says why
    #   needs_review        a human has to look (e.g. too old to backdate)
    #   written_off_manual  an operator waived otherwise billable usage
    #   settled_manual      recovered outside MeterEvents (invoice ref required)
    disposition = Column(
        String(32), nullable=False, server_default="pending",
    )
    disposition_at = Column(DateTime(timezone=True), nullable=True)
    # Text: a machine reason fits in 64 chars, an operator's explanation does
    # not, and an over-length reason makes Postgres reject the whole settlement.
    disposition_reason = Column(Text, nullable=True)
    # Who decided, and what recovered it. Separate columns because these are the
    # two questions asked long after the fact, and neither should need a
    # sentence parsed to answer it.
    disposition_actor = Column(String(128), nullable=True)
    disposition_reference = Column(String(128), nullable=True)

    # When the usage HAPPENED — not when this row was written. `created_at` is
    # server_default=now(), the transaction clock during ingest reconciliation,
    # which can be well after the lookup. Stripe bills a MeterEvent into the
    # subscription period containing its timestamp and refuses one older than 35
    # days, so billing against `created_at` would charge the wrong period.
    # NULL for rows written before migration 092: it cannot be reconstructed,
    # and inventing one would produce a confident, billable lie.
    usage_at = Column(DateTime(timezone=True), nullable=True)


# ─── Sprint 7.3: Referral program ────────────────────────────────────────────


class ReferralEvent(Base):
    """Append-only audit log of referral credit grants.

    One row per successful referee → paid conversion. The unique
    constraint on referee_id is the idempotency guard — if the Stripe
    webhook replays a checkout.session.completed event, the second
    INSERT conflicts and the bonus is not granted twice.
    """

    __tablename__ = "referral_events"
    __table_args__ = (
        UniqueConstraint("referee_id", name="uq_referral_events_referee"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    referrer_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    referee_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
    )
    amount_cents = Column(Integer, nullable=False)
    reason = Column(String(64), nullable=False)
    # e.g. "referee_converted_to_paid"
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DialerDelivery(Base):
    """Per-contact outbox for native dialer connectors (Thread 3).

    The generic webhook push is a single batch POST, but bulk-less native dialers
    (e.g. PhoneBurner) require one POST per contact, so partial success is the norm
    (some delivered, some rate-limited/401). The job-level Job.dialer_pushed_at
    claim only means "outbox materialized" — durable per-contact state lives here so
    a replay re-sends ONLY the rows that aren't 'delivered', never re-pushing a
    contact that already landed (Codex).

    Materialized by dialer_push_sweep (one row per dialer-ready lead) and drained in
    bounded chunks by process_dialer_outbox. Credentials are NEVER stored here — the
    processor re-reads them from the scraper_config at send time.
    """

    __tablename__ = "dialer_deliveries"

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    job_id = Column(
        UUID(as_uuid=False),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    result_id = Column(
        UUID(as_uuid=False),
        ForeignKey("results.id", ondelete="CASCADE"),
        nullable=False,
    )
    user_id = Column(
        UUID(as_uuid=False),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
    )
    scraper_config_id = Column(
        UUID(as_uuid=False),
        ForeignKey("scraper_configs.id", ondelete="CASCADE"),
        nullable=False,
    )
    vendor_id = Column(String(32), nullable=False)
    # pending | sending | delivered | failed | skipped | unknown (may have landed)
    status = Column(String(16), nullable=False, default="pending", index=True)
    attempts = Column(Integer, nullable=False, default=0)
    last_error = Column(String(256), nullable=True)
    # When it last became pending or sending. NULL: queued before migration 185.
    touched_at = Column(DateTime(timezone=True), nullable=True)
    vendor_response_code = Column(Integer, nullable=True)
    vendor_contact_id = Column(String(128), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    delivered_at = Column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        # One outbox row per (job, result) — idempotent materialization; a re-run
        # sweep can ON CONFLICT DO NOTHING instead of duplicating contacts.
        UniqueConstraint("job_id", "result_id", name="uq_dialer_delivery_job_result"),
        # The chunk drain + replay both scan pending/failed rows for a job.
        Index("ix_dialer_deliveries_job_status", "job_id", "status"),
    )


class NtsNotice(Base):
    """NTS Tier 1 (migration 058): shared cache of Notice-of-Trustee-Sale auction
    data parsed from legal newspapers (WA RCW 61.24.040 mandates publication).

    SHARED reference table, NOT tenant-scoped — like CountyRecord / skip_trace_cache.
    The crawler (workers/nts_crawler, system role) upserts notices; the matcher
    attaches the auction fields onto each tenant's pre_foreclosure Results. The app
    never reads this directly, so it is system-only under RLS (no app grant/policy).

    Natural key is (source, ts_number) — TS numbers collide across trustees/sources,
    so bare ts_number is not unique. raw_hash detects source/parser drift for reparse;
    is_active flips false once the auction is past (kept for audit, excluded from match).
    """

    __tablename__ = "nts_notices"
    __table_args__ = (
        UniqueConstraint("source", "ts_number", name="uq_nts_notices_source_ts"),
        CheckConstraint(
            "principal_owing_basis IN ('principal', 'sum_owing')",
            name="ck_nts_notices_principal_owing_basis",
        ),
        CheckConstraint(
            "address_source IS NULL OR address_source IN ('assessor_situs', 'notice')",
            name="ck_nts_notices_address_source",
        ),
        Index(
            "ix_nts_notices_addr_active", "property_address_normalized",
            postgresql_where=text("is_active AND property_address_normalized IS NOT NULL"),
        ),
        Index(
            "ix_nts_notices_parcel_active", "parcel",
            postgresql_where=text("is_active AND parcel IS NOT NULL"),
        ),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    source = Column(String(32), nullable=False)
    ts_number = Column(String(64), nullable=False)
    county = Column(String(64), nullable=True)
    state = Column(String(2), nullable=True)
    parcel = Column(String(64), nullable=True)
    property_address = Column(String(512), nullable=True)
    property_address_normalized = Column(String(512), nullable=True)
    auction_date = Column(Date, nullable=True)
    auction_time = Column(String(16), nullable=True)
    auction_location = Column(String(512), nullable=True)
    grantor = Column(String(512), nullable=True)
    trustee = Column(String(255), nullable=True)
    beneficiary = Column(String(255), nullable=True)
    principal_owing = Column(Numeric(12, 2), nullable=True)
    # 'principal' | 'sum_owing' (an unlabelled Section IV total); NULL = unknown,
    # never presented as principal (migration 128).
    principal_owing_basis = Column(String(16), nullable=True)
    note_amount = Column(Numeric(12, 2), nullable=True)
    nod_date = Column(String(32), nullable=True)
    source_url = Column(String(512), nullable=True)
    raw_hash = Column(String(64), nullable=True)
    # Newest weekly-PDF issue the values came from (migration 127); NULL for HTML
    # sources. An older issue may only fill gaps (nts_crawler._upsert_notice).
    issue_date = Column(Date, nullable=True)
    is_active = Column(Boolean, nullable=False, server_default=text("true"))
    fetched_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    # Migration 132: the privacy rule that withholds this notice's grantor. While set,
    # the notice has no grantor and is inactive (CHECK); every reader skips it.
    privacy_suppression_id = Column(
        UUID(as_uuid=False), ForeignKey("privacy_suppressions.id", ondelete="RESTRICT"),
        nullable=True)
    # Migration 156: a recorded Discontinuance cancelled this sale. Sticky (the upsert
    # never writes it) and read by every pass, live or past: a cancelled sale is never
    # an auction lead and never stamps an auction onto a pre-foreclosure lead.
    cancelled_at = Column(DateTime(timezone=True), nullable=True)
    # Migration 164: 'assessor_situs' when property_address is the parcel's current site
    # address, looked up and frozen at approval; 'notice' when it is what the notice
    # printed; NULL for every older row and other source. address_on_notice keeps the
    # printed address when the assessor's replaced it.
    address_source = Column(String(32), nullable=True)
    address_on_notice = Column(String(512), nullable=True)


class NtsRecorderDocument(Base):
    """NTS documents read by OCR from a county recorder, staged for operator review
    (migration 158). A notice reaches nts_notices only once approved; ``ocr_text`` (the
    borrower's name is in it) is kept only while the row awaits review. Shared,
    system-only like NtsNotice."""

    __tablename__ = "nts_recorder_documents"
    __table_args__ = (
        UniqueConstraint("county", "transaction_item_id",
                         name="uq_nts_recorder_documents_county_item"),
        CheckConstraint(
            "status IN ('pending_review', 'approved', 'rejected', 'superseded', 'failed', "
            "'discontinuance')",
            name="ck_nts_recorder_documents_status",
        ),
        CheckConstraint("status = 'pending_review' OR ocr_text IS NULL",
                        name="ck_nts_recorder_documents_text_retention"),
        CheckConstraint(
            "status IN ('pending_review', 'failed', 'discontinuance') OR "
            "(reviewed_by IS NOT NULL AND reviewed_at IS NOT NULL)",
            name="ck_nts_recorder_documents_decided",
        ),
        Index("ix_nts_recorder_documents_pending", "county", "record_date",
              postgresql_where=text("status = 'pending_review'")),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    county = Column(String(64), nullable=False)
    state = Column(String(2), nullable=False)
    transaction_item_id = Column(String(32), nullable=False)
    # The recording's full entry name where the recorder's ids are not stable (Cowlitz
    # Laserfiche re-indexed 2026-11-17): unique per county when set (migration 170).
    entry_name = Column(String(64), nullable=True)
    instrument_number = Column(String(32), nullable=False)
    doc_code = Column(String(16), nullable=False)
    record_date = Column(Date, nullable=False)
    recording_apn = Column(String(64), nullable=True)
    related_deed_of_trust = Column(String(32), nullable=True)
    pdf_sha256 = Column(String(64), nullable=True)
    page_count = Column(Integer, nullable=True)
    ocr_text = Column(Text, nullable=True)
    ocr_engine = Column(String(64), nullable=True)
    parser_version = Column(String(32), nullable=True)
    fields = Column(JSONB, nullable=True)
    status = Column(String(16), nullable=False, server_default="pending_review")
    decision_note = Column(Text, nullable=True)
    reviewed_by = Column(String(255), nullable=True)
    reviewed_at = Column(DateTime(timezone=True), nullable=True)
    nts_notice_id = Column(UUID(as_uuid=False), ForeignKey("nts_notices.id", ondelete="SET NULL"),
                           nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class PacsTaxStatus(Base):
    """Per-parcel property-tax status read off a county's PACS page (migration 151).

    For counties that publish no delinquent list (Asotin first): one row per parcel in
    the county's inventory, refreshed by the rolling crawler (workers/pacs_tax_crawler,
    system role). SHARED and system-only under RLS like nts_notices; tenants get leads
    through the ordinary job pipeline (scrapers/asotin_wa_tax_delinquent).

    ``checked_at`` moves only on a settled answer, so a failing pass never makes the
    cache look fresh; ``attempted_at`` orders the round-robin. Owner name and addresses
    are kept ONLY for a parcel that owes past-due tax (data minimisation), and only
    when the privacy rules allow it.
    """

    __tablename__ = "pacs_tax_status"
    __table_args__ = (UniqueConstraint("county", "state", "parcel_id", name="uq_pacs_tax_status_parcel"),)

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    county = Column(String(64), nullable=False)
    state = Column(String(4), nullable=False)
    parcel_id = Column(String(64), nullable=False)
    outcome = Column(String(32), nullable=True)  # last settled pacs_tax outcome
    as_of = Column(Date, nullable=True)
    delinquent_amount = Column(Numeric(12, 2), nullable=True)
    oldest_delinquent_year = Column(Integer, nullable=True)
    years_owing = Column(JSON, nullable=True)
    owner_name = Column(String(512), nullable=True)
    property_address = Column(String(512), nullable=True)
    mailing_address = Column(String(512), nullable=True)
    attempted_at = Column(DateTime(timezone=True), nullable=True)
    checked_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    privacy_suppression_id = Column(
        UUID(as_uuid=False), ForeignKey("privacy_suppressions.id", ondelete="RESTRICT"),
        nullable=True)


class TaxSummonsVersion(Base):
    """One distinct digest of a county Treasurer's tax-foreclosure Notice and Summons PDF
    (migration 173). The county re-uploads the PDF as parcels redeem, so each digest is
    reviewed on its own: pending -> published (by an operator) -> superseded. At most one
    published version per county; ``seen_order`` is the order digests were first seen.
    ``manifest`` (rows per exhibit page) and ``case_number`` are the operator's reading of
    the PDF; ``revision`` names the current load, ``published_revision`` the approved one.
    Shared, system-only like PacsTaxStatus. tax_summons.py documents the review flow."""

    __tablename__ = "tax_summons_versions"
    __table_args__ = (
        UniqueConstraint("county", "state", "sha256", name="uq_tax_summons_versions_digest"),
        UniqueConstraint("county", "state", "seen_order", name="uq_tax_summons_versions_seen"),
        UniqueConstraint("county", "state", "published_seq", name="uq_tax_summons_versions_published_seq"),
        Index("uq_tax_summons_versions_one_published", "county", "state", unique=True,
              postgresql_where=text("status = 'published'")),
        CheckConstraint("status IN ('pending', 'published', 'superseded')", name="ck_tax_summons_versions_status"),
        CheckConstraint("sha256 ~ '^[0-9a-f]{64}$'", name="ck_tax_summons_versions_sha256"),
        CheckConstraint("county ~ '^[a-z]+( [a-z]+)*$' AND state ~ '^[A-Z]{2}$'",
                        name="ck_tax_summons_versions_place"),
        CheckConstraint("seen_order > 0 AND revision >= 0", name="ck_tax_summons_versions_counters"),
        CheckConstraint("case_number IS NULL OR case_number ~ '^[0-9]{2}-[0-9]-[0-9]{5}-[0-9]{2}$'",
                        name="ck_tax_summons_versions_case"),
        CheckConstraint("amount_as_of IS NULL OR amount_as_of BETWEEN DATE '2000-01-01' AND DATE '2100-12-31'",
                        name="ck_tax_summons_versions_as_of"),
        CheckConstraint(
            "(published_at IS NULL) = (published_by IS NULL) "
            "AND (published_at IS NULL) = (published_revision IS NULL) "
            "AND (published_at IS NULL) = (published_seq IS NULL) "
            "AND (published_at IS NULL OR (case_number IS NOT NULL AND amount_as_of IS NOT NULL "
            "AND published_revision > 0 AND published_seq > 0)) "
            "AND (status <> 'published' OR published_at IS NOT NULL)",
            name="ck_tax_summons_versions_published"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    county = Column(String(64), nullable=False)
    state = Column(String(4), nullable=False)
    source_url = Column(Text, nullable=False)
    sha256 = Column(String(64), nullable=False)
    seen_order = Column(Integer, nullable=False, server_default=FetchedValue())  # set by the seal trigger
    status = Column(String(16), nullable=False, default="pending", server_default="pending")
    case_number = Column(String(32), nullable=True)
    manifest = Column(JSON(none_as_null=True), nullable=True)
    amount_as_of = Column(Date, nullable=True)  # the summons' "Taxes and Interest Due As Of" date  # {"<page>": <rows on that page>}
    revision = Column(Integer, nullable=False, default=0, server_default="0")
    revision_txid = Column(BigInteger, nullable=True)  # set by the seal trigger: who may fill the revision
    first_seen_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    last_checked_at = Column(DateTime(timezone=True), nullable=True)
    published_by = Column(String(64), nullable=True)
    published_at = Column(DateTime(timezone=True), nullable=True)
    published_revision = Column(Integer, nullable=True)
    published_seq = Column(Integer, nullable=True)  # publication order, set by the seal trigger
    superseded_after_seq = Column(Integer, nullable=True)  # set by the seal trigger when superseded


class TaxSummonsObservation(Base):
    """What the watcher last confirmed a county serves (migration 173): one row per county.

    ``current_version_id`` is the copy confirmed at ``confirmed_at``; ``status`` is the
    latest check's outcome (``ok``, or a hold: ``link_missing``, ``page_failed``,
    ``download_failed``, ``ambiguous``, ``rollback``). Both clocks are the database's.
    ``claim_token`` fences watcher runs: a run records only with the token it claimed, so a
    late run never overwrites a newer one. Publication needs the version to be current."""

    __tablename__ = "tax_summons_observations"
    __table_args__ = (
        CheckConstraint("status IN ('unknown', 'ok', 'link_missing', 'page_failed', 'download_failed', "
                        "'ambiguous', 'rollback')", name="ck_tax_summons_observations_status"),
        CheckConstraint("status <> 'ok' OR (current_version_id IS NOT NULL AND confirmed_at IS NOT NULL)",
                        name="ck_tax_summons_observations_ok"),
        CheckConstraint("claim_token >= 0 AND (link_year IS NULL OR link_year BETWEEN 2000 AND 2100)",
                        name="ck_tax_summons_observations_values"),
    )

    county = Column(String(64), primary_key=True)
    state = Column(String(4), primary_key=True)
    status = Column(String(16), nullable=False, default="unknown", server_default="unknown")
    current_version_id = Column(UUID(as_uuid=False), ForeignKey("tax_summons_versions.id", ondelete="RESTRICT"),
                                nullable=True)
    link_url = Column(Text, nullable=True)
    link_year = Column(Integer, nullable=True)
    max_link_year = Column(Integer, nullable=True)
    checked_at = Column(DateTime(timezone=True), nullable=True)
    confirmed_at = Column(DateTime(timezone=True), nullable=True)
    claim_token = Column(BigInteger, nullable=False, default=0, server_default="0")
    claim_expires_at = Column(DateTime(timezone=True), nullable=True)


class TaxSummonsRow(Base):
    """A summons row as an operator typed it, under one load ``revision`` of one version
    (migration 173). Append-only: a reload adds a revision. Only an ``eligible`` row of a
    published version's ``published_revision`` may become a lead; ``redeemed`` (the
    county's stamp), ``unreadable`` and ``excluded`` rows prove every row was accounted for."""

    __tablename__ = "tax_summons_rows"
    __table_args__ = (
        UniqueConstraint("version_id", "revision", "page", "row_no", name="uq_tax_summons_rows_locator"),
        Index("uq_tax_summons_rows_parcel", "version_id", "revision", "parcel_id", unique=True,
              postgresql_where=text("parcel_id IS NOT NULL")),
        CheckConstraint("eligibility IN ('eligible', 'redeemed', 'unreadable', 'excluded')",
                        name="ck_tax_summons_rows_eligibility"),
        CheckConstraint("eligibility <> 'redeemed' OR parcel_id IS NOT NULL",
                        name="ck_tax_summons_rows_redeemed_parcel"),
        CheckConstraint("revision > 0 AND page > 0 AND row_no > 0", name="ck_tax_summons_rows_locator"),
        CheckConstraint("parcel_id IS NULL OR parcel_id ~ '^[0-9]{4,32}$'", name="ck_tax_summons_rows_parcel"),
        CheckConstraint("amount_due IS NULL OR (amount_due > 0 AND amount_due <= 10000000)",
                        name="ck_tax_summons_rows_amount"),
        CheckConstraint(
            "CASE WHEN tax_years IS NULL THEN true WHEN json_typeof(tax_years) <> 'array' THEN false "
            "ELSE json_array_length(tax_years) > 0 AND NOT jsonb_path_exists(tax_years::jsonb, "
            "'$[*] ? (@.type() != \"number\" || @ < 1990 || @ > 2100 || @ != @.floor())') END",
            name="ck_tax_summons_rows_tax_years"),
        CheckConstraint(
            "eligibility <> 'eligible' OR (parcel_id IS NOT NULL AND amount_due IS NOT NULL "
            "AND tax_years IS NOT NULL)",
            name="ck_tax_summons_rows_eligible_complete"),
        CheckConstraint(
            "(eligibility = 'excluded') = (exclusion_reason IS NOT NULL) AND (exclusion_reason IS NULL OR "
            "exclusion_reason IN ('duplicate', 'not_a_parcel', 'privacy_request', 'entered_in_error'))",
            name="ck_tax_summons_rows_exclusion_reason"),
        CheckConstraint(
            "reinstate_reason IS NULL OR (eligibility = 'eligible' AND "
            "reinstate_reason IN ('redemption_reversed', 'entered_in_error'))",
            name="ck_tax_summons_rows_reinstate_reason"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    version_id = Column(UUID(as_uuid=False), ForeignKey("tax_summons_versions.id", ondelete="RESTRICT"),
                        nullable=False)
    revision = Column(Integer, nullable=False)
    page = Column(Integer, nullable=False)
    row_no = Column(Integer, nullable=False)
    parcel_id = Column(String(32), nullable=True)
    vested_owner = Column(String(512), nullable=True)
    taxpayer = Column(String(512), nullable=True)
    property_address = Column(String(512), nullable=True)
    mailing_address = Column(String(512), nullable=True)
    amount_due = Column(Numeric(12, 2), nullable=True)
    # none_as_null: no years is SQL NULL, never a JSON null (ck_tax_summons_rows_tax_years).
    tax_years = Column(JSON(none_as_null=True), nullable=True)
    eligibility = Column(String(16), nullable=False)  # eligible | redeemed | unreadable | excluded
    exclusion_reason = Column(String(32), nullable=True)
    reinstate_reason = Column(String(32), nullable=True)
    entered_by = Column(String(64), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    privacy_suppression_id = Column(
        UUID(as_uuid=False), ForeignKey("privacy_suppressions.id", ondelete="RESTRICT"),
        nullable=True)


class TaxSummonsEvent(Base):
    """Append-only audit of summons review (migration 173): codes, revisions and parcel
    numbers, never names. The system role may insert and read, never update or delete."""

    __tablename__ = "tax_summons_events"
    __table_args__ = (
        CheckConstraint("action IN ('manifest', 'loaded', 'entered', 'reinstated', 'published')",
                        name="ck_tax_summons_events_action"),
        CheckConstraint("eligibility IS NULL OR eligibility IN ('eligible', 'redeemed', 'unreadable', 'excluded')",
                        name="ck_tax_summons_events_eligibility"),
        CheckConstraint(
            "reason IS NULL OR (action = 'entered' AND reason IN "
            "('duplicate', 'not_a_parcel', 'privacy_request', 'entered_in_error')) "
            "OR (action = 'reinstated' AND reason IN ('redemption_reversed', 'entered_in_error')) "
            "OR (action = 'manifest' AND reason = 'new_case')",
            name="ck_tax_summons_events_reason"),
        CheckConstraint(
            "(action <> 'reinstated' OR (parcel_id IS NOT NULL AND eligibility IS NOT DISTINCT FROM 'eligible' "
            "AND reason IS NOT NULL)) AND (action <> 'entered' OR eligibility IS NOT NULL)",
            name="ck_tax_summons_events_shape"),
        CheckConstraint("parcel_id IS NULL OR parcel_id ~ '^[0-9]{4,32}$'", name="ck_tax_summons_events_parcel"),
        CheckConstraint("revision > 0", name="ck_tax_summons_events_revision"),
        Index("ix_tax_summons_events_version", "version_id", "at"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    version_id = Column(UUID(as_uuid=False), ForeignKey("tax_summons_versions.id", ondelete="RESTRICT"),
                        nullable=False)
    revision = Column(Integer, nullable=False)
    action = Column(String(16), nullable=False)  # manifest | loaded | entered | reinstated | published
    parcel_id = Column(String(32), nullable=True)
    eligibility = Column(String(16), nullable=True)
    reason = Column(String(32), nullable=True)
    actor = Column(String(64), nullable=False)
    at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class ProbateNoticeRow(Base):
    """A published probate notice to creditors and the parcels tied to it (migration 160).

    Filled by the nwmarket crawler for Asotin (workers/nts_crawler); read by the Asotin
    probate scraper. SHARED and system-only under RLS like nts_notices. ``parcels`` holds
    the estate's parcels decided at crawl time (enrichment/asotin_parcels, owner rule
    "name + family tie"); ``personal_reps`` only decides that tie and is never delivered.
    An erased notice keeps no person (ck_probate_notices_privacy_withheld).
    """

    __tablename__ = "probate_notices"
    __table_args__ = (
        UniqueConstraint("county", "state", "cause_no", name="uq_probate_notices_cause"),
        CheckConstraint(
            "privacy_suppression_id IS NULL OR (decedent IS NULL AND personal_reps IS NULL "
            "AND claims_address IS NULL AND parcels IS NULL)",
            name="ck_probate_notices_privacy_withheld"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    county = Column(String(64), nullable=False)
    state = Column(String(4), nullable=False)
    source = Column(String(32), nullable=False)
    cause_no = Column(String(32), nullable=False)
    first_published = Column(Date, nullable=False)
    decedent = Column(String(256), nullable=True)
    personal_reps = Column(JSON, nullable=True)
    claims_address = Column(String(256), nullable=True)
    advert_id = Column(String(32), nullable=True)
    pdf_url = Column(String(512), nullable=True)
    match_outcome = Column(String(16), nullable=True)  # matched | held | failed
    held_reasons = Column(JSON, nullable=True)
    parcels = Column(JSON, nullable=True)
    matched_at = Column(DateTime(timezone=True), nullable=True)
    fetched_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    privacy_suppression_id = Column(
        UUID(as_uuid=False), ForeignKey("privacy_suppressions.id", ondelete="RESTRICT"),
        nullable=True)


class SharedScrape(Base):
    """One day's county scrape, reused by runs asking the same question (migration 186).
    System-only under RLS; every reader and writer is src/workers/shared_scrape.py."""

    __tablename__ = "shared_scrapes"

    key = Column(String(64), primary_key=True)
    payload = Column(Text, nullable=False)
    generation = Column(Integer, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    expires_at = Column(DateTime(timezone=True), nullable=False)


class ExternalSourceHealth(Base):
    """Health of an EXTERNAL enrichment source (migration 083).

    Distinct from `county_connectors.health_status`, which tracks county SCRAPER
    TARGETS. This tracks third-party services we call *during* enrichment —
    eRealProperty, King ArcGIS, Tracerfy — so that a source which starts
    throttling us is skipped by EVERY worker and backfill until a canary clears
    it, not just by the run that noticed.

    Why durable (Postgres) rather than a Redis TTL: the cooldown after a block is
    measured in DAYS, a Redis flush must not silently un-block a source, and ops
    needs to see WHY and SINCE WHEN. Redis stays the transport for other things;
    this is a slow-moving operational fact, not hot-path state.

    SYSTEM-written (Celery workers / the canary via system_sync_session), never
    user-scoped — there is exactly one row per source across all tenants, because
    the block is on our egress IP, not on a tenant.
    """

    __tablename__ = "external_source_health"

    # Stable slug, e.g. "king_erealproperty". PK so a source can never be duplicated.
    source_key = Column(String(64), primary_key=True)
    # healthy | throttled | blocked. 'throttled' = backing off; 'blocked' =
    # confirmed refusing us. Both mean "do not call", they differ in severity.
    status = Column(String(16), nullable=False, default="healthy")
    # Why it was marked. Operator-facing, never PII.
    reason = Column(String(512), nullable=True)
    # When this unhealthy episode STARTED (not updated by repeated probes), so the
    # true outage length stays visible.
    first_seen_at = Column(DateTime(timezone=True), nullable=True)
    # No calls — including canary probes — before this. THE enforcement field.
    cooldown_until = Column(DateTime(timezone=True), nullable=True)
    last_probe_at = Column(DateTime(timezone=True), nullable=True)
    last_success_at = Column(DateTime(timezone=True), nullable=True)
    # Drives the escalating cooldown (24h -> 48h -> 72h cap).
    consecutive_probe_failures = Column(Integer, nullable=False, default=0)
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class StripeWebhookEvent(Base):
    """A Stripe webhook event whose handling has COMMITTED (migration 095).

    The row is inserted in the same transaction as the entitlement changes the
    event caused, so "recorded" and "applied" cannot disagree: a handler that
    raises, a failed commit, or a process killed mid-request leaves no row, and
    Stripe's retry is processed. It replaced a Redis claim that was written
    before handling and so could swallow the retry of an event that never took
    effect, which for a fully discounted checkout is the only event that
    activates the plan.

    Not tenant data: event ids and types only, written by the API webhook.
    """

    __tablename__ = "stripe_webhook_events"

    event_id = Column(String(255), primary_key=True)
    event_type = Column(String(100), nullable=False)
    processed_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


# ── Contact lookup action ledger (migration 101, Phase 1b-1a) ────────────────
# The durable home for a "look up contacts" action. Nothing writes these tables
# yet: the quote endpoint lands in 1b-1c and the writers in 1b-2.

# Every verdict a quoted lead can hold. Canonical here; migration 101 keeps its
# own copy (a migration must keep working when application code moves on, the
# convention set by migration 100), and a test asserts the two have not drifted.
CONTACT_LOOKUP_DISPOSITIONS = (
    "quoted",
    "newly_queued", "reused", "already_answered", "in_progress_elsewhere",
    "ineligible", "released", "abandoned",
    "excluded_no_address", "excluded_placeholder_address",
    "excluded_settled_code_violation", "excluded_atip_policy",
    "excluded_not_traceable",
    "answered_hit", "answered_miss", "unmatched_billable", "errored_unsubmitted",
    # Migration 107: accepted by Tracerfy, unmatched, in a queue billing did NOT bill.
    "unmatched_unbilled",
)

# What a user-scoped (API) session may create. Everything else is a worker
# verdict or a terminal answer and is refused by the trigger below.
CONTACT_LOOKUP_API_INITIAL_DISPOSITIONS = (
    "quoted",
    "excluded_no_address", "excluded_placeholder_address",
    "excluded_settled_code_violation", "excluded_atip_policy",
    "excluded_not_traceable",
)

CONTACT_LOOKUP_ACTION_STATUSES = (
    "dispatching", "running", "claimed", "settled", "failed", "expired",
)

# What actually happened to the last lookup bought for a lead. NULL = UNKNOWN.
# The split that matters: `provider_rejected` was never charged and may be
# retried; `provider_accepted_unmatched` WAS charged and must never be.
RESULT_TRACE_OUTCOMES = (
    "provider_rejected",
    "provider_accepted_unmatched",
    "provider_answered_hit",
    "provider_answered_miss",
    "locally_cancelled",
)


def _sql_str_list(values) -> str:
    return ", ".join(f"'{v}'" for v in values)


class ContactLookupAction(Base):
    """One "look up contacts" action: a confirmed, priced, durable request.

    Created by the API at confirm time with status `dispatching`, so the worker
    always has a durable home for its dispositions even if it never runs.
    Migration 101's `contact_lookup_actions_guard` trigger holds a user-scoped
    session to exactly that: create in `dispatching`, then stamp `dispatched_at`
    once. Every other hop is the worker's, through `system_sync_session()`.
    """

    __tablename__ = "contact_lookup_actions"
    __table_args__ = (
        UniqueConstraint("quote_id", name="uq_contact_lookup_actions_quote"),
        # Parent of both child tables below, via tenant-carrying composite FKs.
        UniqueConstraint("id", "user_id", name="uq_contact_lookup_actions_id_user"),
        ForeignKeyConstraint(
            ["job_id", "user_id"], ["jobs.id", "jobs.user_id"],
            ondelete="CASCADE", name="fk_contact_lookup_actions_job_tenant",
        ),
        CheckConstraint(
            f"status IN ({_sql_str_list(CONTACT_LOOKUP_ACTION_STATUSES)})",
            name="ck_contact_lookup_actions_status",
        ),
        # The one count the API writes (at confirm, the quoted set's size).
        CheckConstraint("quoted_count >= 0", name="ck_contact_lookup_actions_quoted_count"),
        Index("ix_contact_lookup_actions_user", "user_id"),
        Index("ix_contact_lookup_actions_job_tenant", "job_id", "user_id"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    # No inline ForeignKey: the composite FK above owns this column.
    job_id = Column(UUID(as_uuid=False), nullable=False)
    category = Column(String(32), nullable=False)
    # Unique, so a retried confirm resolves to the SAME action from the database
    # rather than creating a second one (finding 15-13).
    quote_id = Column(String(64), nullable=False)
    status = Column(String(16), nullable=False, default="dispatching")
    status_reason = Column(String(255), nullable=True)
    status_changed_at = Column(DateTime(timezone=True), nullable=True)
    # What the customer was SHOWN. Billing NEVER derives from this; storing both
    # is what makes quote-vs-invoice drift detectable (finding 15-17).
    unit_price_cents = Column(Integer, nullable=False)
    currency = Column(String(3), nullable=False)
    pricing_version = Column(String(32), nullable=False)
    # A CACHE. contact_lookup_action_results is the source of truth and these are
    # fully recomputable from it, so a late redelivery re-derives the same numbers
    # instead of overwriting them with zeros.
    quoted_count = Column(Integer, nullable=False, default=0)
    claimed_count = Column(Integer, nullable=False, default=0)
    reused_count = Column(Integer, nullable=False, default=0)
    newly_queued_count = Column(Integer, nullable=False, default=0)
    billable_rows = Column(Integer, nullable=False, default=0)
    # An advanced trace costs 2 Tracerfy credits but bills 1 row; the gap is
    # recorded per action so it can be priced later (decision D2).
    tracerfy_credits = Column(Integer, nullable=False, default=0)
    truncated = Column(Boolean, nullable=False, default=False)
    # Migration 107 (consult r1 V6): the quote as the customer saw it -- counts,
    # exclusions, the pinned planner policy (15-14), access, trial allowance,
    # window. Written once by the API at INSERT; the guard freezes it after.
    quote_snapshot = Column(JSONB, nullable=False, server_default=text("'{}'::jsonb"))
    # Fences a stalled worker that wakes up after the reconciler terminalized it.
    lease_token = Column(String(64), nullable=True)
    lease_expires_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    dispatched_at = Column(DateTime(timezone=True), nullable=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    claimed_at = Column(DateTime(timezone=True), nullable=True)
    settled_at = Column(DateTime(timezone=True), nullable=True)


class ContactLookupActionResult(Base):
    """One verdict per quoted lead per action — the source of truth.

    Every quoted lead gets a row, not only the claimed ones: a reused answer and
    a lead that became ineligible elsewhere both create NO pending row, so
    pending rows alone could never tell them apart.
    """

    __tablename__ = "contact_lookup_action_results"
    __table_args__ = (
        UniqueConstraint(
            "action_id", "result_id", name="uq_contact_lookup_action_results_pair"
        ),
        ForeignKeyConstraint(
            ["action_id", "user_id"],
            ["contact_lookup_actions.id", "contact_lookup_actions.user_id"],
            ondelete="CASCADE", name="fk_contact_lookup_action_results_action_tenant",
        ),
        ForeignKeyConstraint(
            ["result_id", "user_id"], ["results.id", "results.user_id"],
            ondelete="CASCADE", name="fk_contact_lookup_action_results_result_tenant",
        ),
        CheckConstraint(
            f"disposition IN ({_sql_str_list(CONTACT_LOOKUP_DISPOSITIONS)})",
            name="ck_contact_lookup_action_results_disposition",
        ),
        Index("ix_contact_lookup_action_results_action_tenant", "action_id", "user_id"),
        Index("ix_contact_lookup_action_results_result_tenant", "result_id", "user_id"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    action_id = Column(UUID(as_uuid=False), nullable=False)
    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    result_id = Column(UUID(as_uuid=False), nullable=False)
    disposition = Column(String(40), nullable=False)
    decided_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class ContactLookupActionEvent(Base):
    """Append-only history of an action, for a disputed charge.

    A single pair of status columns can only ever show the latest hop; a dispute
    needs the whole path. Append-only in the GRANTS for BOTH roles: history that
    the thing which wrote it can edit is not evidence.
    """

    __tablename__ = "contact_lookup_action_events"
    __table_args__ = (
        ForeignKeyConstraint(
            ["action_id", "user_id"],
            ["contact_lookup_actions.id", "contact_lookup_actions.user_id"],
            ondelete="CASCADE", name="fk_contact_lookup_action_events_action_tenant",
        ),
        Index("ix_contact_lookup_action_events_action_tenant", "action_id", "user_id"),
    )

    id = Column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    action_id = Column(UUID(as_uuid=False), nullable=False)
    user_id = Column(
        UUID(as_uuid=False), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    # Set when the hop belongs to ONE lead (a release, an abandonment), so a
    # partially claimed action reconstructs lead by lead, not only in aggregate.
    result_id = Column(UUID(as_uuid=False), nullable=True)
    from_status = Column(String(40), nullable=True)
    to_status = Column(String(40), nullable=False)
    reason = Column(String(255), nullable=True)
    lease_token = Column(String(64), nullable=True)
    at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


# The disposition guard (finding 16-6) lives ONLY in migration 101.
#
# It is deliberately NOT mirrored here as a create_all DDL, even though several
# comments in this file and in migrations 049 and 089 say that mirroring is what
# gives test databases their functions. That belief is stale: NOTHING in this
# repository calls `create_all`. The local rig
# (`C:/Users/Windows/bl-testenv/run-full-pytest.sh`) and CI
# (`.github/workflows`, `alembic upgrade head`) both build the test schema from
# MIGRATIONS, and `tests/conftest.py` mentions neither. So the trigger really is
# present in every test database, and a mirror here would be dead code plus a
# second copy to keep byte-identical for no benefit.
#
# Codex round 16 (16-12) argued the opposite and it was wrong on the premise,
# which is worth recording: the claim sounded right BECAUSE the codebase keeps
# asserting it about itself.
