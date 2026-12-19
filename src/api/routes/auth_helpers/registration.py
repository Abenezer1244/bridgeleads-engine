"""Body logic for POST /auth/register and POST /auth/verify-email.

Two registration modes, selected by settings.EMAIL_VERIFICATION_ENABLED:

  * OFF (legacy, default): register creates the account immediately and returns
    session tokens (201). A duplicate email returns a generic 400 (the message +
    timing are enumeration-safe, but the 201-vs-400 status is itself an oracle).

  * ON (enumeration-safe): register returns the SAME neutral 200 for a new vs
    existing email and issues NO tokens. A new signup is staged in
    pending_registrations (NOT a real users row — closes account-squatting); the
    account is created only when the emailed verification link is redeemed at
    /auth/verify-email, which then auto-logs-in.

The route decorators + signatures stay in auth.py; this holds the moved bodies.
"""

import secrets
import uuid
from datetime import UTC, date, datetime, timedelta

from fastapi import BackgroundTasks, HTTPException, Request, Response, status
from sqlalchemy import delete, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.auth import create_token_pair, hash_password_async, password_work_slot
from src.api.middleware import audit_log, once_per, rate_limit, release_once
from src.api.schemas import RegisterResponse, TokenResponse, UserRegister, VerifyEmailRequest
from src.api.task_publish import PublishBusyError, publish
from src.config import settings
from src.config.constants import (
    LEGAL_DOCUMENT_VERSIONS,
    PREVIOUS_PRIVACY_ACCEPTED_UNTIL,
    PREVIOUS_PRIVACY_VERSION,
    TRIAL_PERIOD_DAYS,
)
from src.db import PendingRegistration, User
from src.db.models import LegalAcceptance
from src.utils.crypto import blind_index
from src.utils.logger import email_fingerprint, setup_logger

from .tokens import _VERIFY_TOKEN_EXPIRE_SECONDS, _decode_verify_token
from .user_sessions import stage_session

_logger = setup_logger("api.auth.register")

# At most one duplicate-signup notice per address per 24h (email-bomb guard).
_DUP_SIGNUP_NOTICE_TTL = 86400

# Referral-code alphabet: excludes ambiguous chars (0/O, 1/I/L) so a shared code
# is unambiguous when read aloud.
_REF_ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"

# Verified-flow registration never hashes a real password (the password is set at
# verify), so both the new-email and existing-email branches burn one bcrypt over
# this fixed dummy. The ~250ms constant dwarfs the one-DB-insert delta between the
# two branches, shrinking the residual timing oracle (Codex P2).
_TIMING_DUMMY_PASSWORD = "timing-parity-burn-not-a-real-password"


def _integrity_error_fields(exc: IntegrityError) -> dict[str, str]:
    """Pull ONLY schema-controlled, PII-free diagnostics off an asyncpg
    IntegrityError so a failed insert is debuggable from logs without ever
    emitting row values. asyncpg exposes the structured fields on the driver
    error (``exc.orig``) or its ``__cause__``; we never log ``str(exc)`` /
    ``detail`` because those can echo the offending values.
    """
    fields: dict[str, str] = {}
    orig = getattr(exc, "orig", None)
    for obj in (orig, getattr(orig, "__cause__", None)):
        if obj is None:
            continue
        for name in ("sqlstate", "constraint_name", "table_name", "column_name"):
            val = getattr(obj, name, None)
            if val and name not in fields:
                fields[name] = str(val)
    return fields


def _is_duplicate_email_violation(fields: dict[str, str]) -> bool:
    """True iff an IntegrityError is specifically the users.email_hmac UNIQUE race
    — i.e. a concurrent signup for an address that ALREADY exists. We must NOT
    treat other violations (referral_code race, a not-null/check/enum failure)
    as duplicates: telling that user 'you already have an account' would be
    false. Matches on SQLSTATE 23505 (unique_violation) + the email_hmac
    constraint name (substring — robust to the exact generated name).
    """
    if fields.get("sqlstate") != "23505":
        return False
    # Verified constraint name: migration 053 creates UNIQUE "users_email_hmac_key".
    # Substring match stays correct across the default-named index too. If the
    # name ever changes, the race branch degrades safely (still generic) rather
    # than mis-firing on the wrong constraint.
    return "email_hmac" in (fields.get("constraint_name") or "")


async def _notify_existing_account(email: str) -> None:
    """Best-effort out-of-band notice to the inbox owner of an EXISTING account
    that a signup was attempted for their address (the client only ever sees the
    generic response — no enumeration). Enqueued as a Celery task so the actual
    send is off the request path. Gated to at most once per address per 24h
    (email-bomb guard, IP-independent). Never raises — registration must still
    return its response even if Redis/broker are down.
    """
    fp = email_fingerprint(email)
    key = f"dupsignup:{fp}"
    # Claim the 24h gate atomically (SET NX). once_per fails CLOSED on a Redis
    # error, so a Redis outage simply skips the notice rather than spamming.
    if not await once_per(key, _DUP_SIGNUP_NOTICE_TTL):
        return
    try:
        from src.utils.crypto import seal_task_args
        from src.workers.onboarding_emails import send_duplicate_signup_email
        # P0-04b: the address travels sealed, never as a plain broker argument.
        sealed = seal_task_args({"email": email})
        await publish(lambda: send_duplicate_signup_email.delay(sealed=sealed))
    except PublishBusyError:
        # Definitely not sent: RELEASE the gate so an attempt within 24h can retry.
        _logger.warning("dup-signup notify not published, publisher busy (fp=%s)", fp)
        await release_once(key)
    except Exception as exc:  # noqa: BLE001 — never break the response on a broker blip
        # Timeout or broker error: it may still be delivered, so the gate stays
        # (a lost notice beats an email bomb). PII-safe log: class only.
        _logger.warning(
            "dup-signup notify enqueue failed (fp=%s): %s", fp, type(exc).__name__
        )


_ALREADY_VERIFIED = "This email is already verified. Please log in."


async def _refuse_spent_link(db: AsyncSession, pending_id: str):
    """Refuse a verification link whose pending row is gone. When THIS link created an
    account (its answer never reached the client: a timeout, a 503 after a lost commit
    acknowledgement), the retry is told to sign in; anything else gets the generic
    answer. Only the holder of the signed link learns this. Never issues tokens."""
    created = (await db.execute(
        select(User.id).where(User.verified_from_pending_id == pending_id)
    )).scalar_one_or_none()
    await db.rollback()
    raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=_ALREADY_VERIFIED if created else "Invalid or expired verification link.",
    )


def _send_welcome_email(email: str) -> None:
    """After the response (a BackgroundTask, in the threadpool: its opt-out read and
    the Resend call both block): a slow send can no longer hold the answer that
    carries a new account's tokens until the client times out. A failure never
    affects the account; it is logged."""
    try:
        from src.workers.onboarding_emails import send_welcome_email

        send_welcome_email(email)
    except Exception as exc:  # the type only: a provider message can echo the address
        _logger.error("welcome email failed (fp=%s, error=%s)",
                      email_fingerprint(email), type(exc).__name__)


async def _generate_referral_code(db: AsyncSession) -> str:
    """Generate a unique 8-char referral code. The DB unique constraint is the
    final authority; we pre-check to avoid most round-trips. Retry on collision."""
    for _ in range(8):
        candidate = "".join(secrets.choice(_REF_ALPHABET) for _ in range(8))
        existing = await db.execute(select(User).where(User.referral_code == candidate))
        if existing.scalar_one_or_none() is None:
            return candidate
    # Extremely unlikely after 8 tries with a 30^8 keyspace.
    raise RuntimeError("Failed to generate unique referral code")


async def _resolve_referrer_id(db: AsyncSession, ref_code: str | None) -> str | None:
    """Resolve a referral code to an active referrer's id. Unknown codes are
    silently dropped — we never leak whether a code exists, and a bad code must
    not block signup."""
    if not ref_code:
        return None
    res = await db.execute(
        select(User).where(User.referral_code == ref_code, User.is_active)
    )
    referrer = res.scalar_one_or_none()
    return referrer.id if referrer is not None else None


async def _create_real_user(
    db: AsyncSession,
    *,
    email: str,
    first_name: str,
    last_name: str,
    password_hash: str,
    referred_by_id: str | None,
    referral_code: str,
    verified_from_pending_id: str | None = None,
) -> User:
    """Insert the real users row (Pro 7-day trial) and flush. Raises
    IntegrityError on the email_hmac UNIQUE race — the caller decides how to map
    it (generic error vs 'already registered, please log in')."""
    # Anchor BOTH billing periods to the start of the current UTC month at
    # creation. Leaving these NULL is what let the daily quota rollover's
    # "IS NULL" arm zero a brand-new user's records_used inside their own
    # signup month (prod: 999 records billed on day 1, counter read 2 the next
    # morning). The columns also carry a server_default + NOT NULL as of
    # migration 086; this is the explicit belt to that suspenders, so the value
    # is right even when the ORM sends the column.
    _now = datetime.now(UTC)
    _period_start = _now.replace(
        day=1, hour=0, minute=0, second=0, microsecond=0
    )
    # The TRIAL is its own entitlement window: [signup, trial_ends_at), not a
    # calendar month (migration 088). Under the calendar rule a 7-day trial that
    # straddled the 1st was reset mid-trial and handed out 2,000 free records —
    # twice the advertised allowance, for free, purely as a function of the
    # signup date. The trial now grants exactly what it says.
    #
    # The anchor is the SIGNUP instant, so when the trial ends the window rolls
    # onto a grid of that user's own rather than back to the 1st. A conversion to
    # paid re-anchors to Stripe's billing_cycle_anchor; that is one of only three
    # events allowed to move an anchor.
    #
    # skip_trace_period_start stays on the calendar month — skip-trace is billed
    # on its own Stripe meter and is deliberately out of scope here.
    # Trial length from the shared constant, not a literal, so the welcome
    # email quotes the SAME window this stamps on trial_ends_at (and, since
    # main derives quota_period_end from it, the quota window too).
    _trial_ends = _now + timedelta(days=TRIAL_PERIOD_DAYS)
    user = User(
        id=str(uuid.uuid4()),
        email=email,
        first_name=first_name,
        last_name=last_name,
        password_hash=password_hash,
        plan="pro",
        records_limit=settings.PLAN_LIMITS["pro"],  # Pro limit during the 7-day trial
        trial_ends_at=_trial_ends,
        quota_anchor_at=_now,
        quota_period_start=_now,
        quota_period_end=_trial_ends,
        # The MIRROR column stays on the calendar month at signup, deliberately.
        # During a deploy the API can be new while a worker still runs the
        # retired calendar reset; that task zeroes rows whose
        # records_period_start is in an earlier month, so a signup-dated mirror
        # would let it wipe a brand-new trial user's counter and hand them a
        # second 1,000 records. A month-start mirror never matches it. The value
        # is harmless until they are first charged — the ledger scoped by it is
        # empty — and the first charging statement rewrites it to the true
        # window start in lockstep. (Codex)
        records_period_start=_period_start,
        skip_trace_period_start=_period_start,
        referral_code=referral_code,
        referred_by_user_id=referred_by_id,
        verified_from_pending_id=verified_from_pending_id,
    )
    db.add(user)
    await db.flush()
    return user


async def _record_legal_acceptance(
    db: AsyncSession,
    user_id: str,
    terms_version: str | None,
    privacy_version: str | None,
    flow: str,
) -> None:
    """Record the Terms + Privacy acceptance for a just-created account, in the
    caller's transaction (so the account and its evidence commit together).

    Written only for a pair legal_versions_to_record() accepts; the rows carry the
    server's constants, never the client's strings, and the database stamps
    accepted_at. A missing or stale pair records nothing: until every client sends
    the fields (Phase 3d) that must not block a signup.
    """
    if terms_version is None and privacy_version is None:
        return
    versions = legal_versions_to_record(terms_version, privacy_version, datetime.now(UTC).date())
    if versions is None:
        _logger.warning(
            "legal acceptance not recorded: submitted versions are not current (flow=%s)",
            flow,
        )
        return
    if versions != LEGAL_DOCUMENT_VERSIONS:
        _logger.info("legal acceptance recorded for the previous privacy version (flow=%s)", flow)
    # legal_acceptances is RLS-isolated on app.current_user_id; there is no session
    # yet, so bind the new account for the rest of this transaction only.
    await db.execute(
        text("SELECT set_config('app.current_user_id', :uid, true)"), {"uid": str(user_id)}
    )
    db.add_all([
        LegalAcceptance(user_id=user_id, document=document, version=version, flow=flow)
        for document, version in versions.items()
    ])
    await db.flush()


def legal_versions_to_record(
    terms_version: str | None, privacy_version: str | None, today: date
) -> dict[str, str] | None:
    """The versions to record for a submitted pair, or None to record nothing.

    The current pair records the current versions. Until PREVIOUS_PRIVACY_ACCEPTED_UNTIL
    (exclusive, UTC), current terms with PREVIOUS_PRIVACY_VERSION records that previous
    version: the text a page opened before the bump showed. Every returned value is a
    server constant, so a row never holds a client-chosen string.
    """
    terms = LEGAL_DOCUMENT_VERSIONS["terms"]
    if terms_version != terms:
        return None
    if privacy_version == LEGAL_DOCUMENT_VERSIONS["privacy"]:
        return dict(LEGAL_DOCUMENT_VERSIONS)
    if privacy_version == PREVIOUS_PRIVACY_VERSION and today < PREVIOUS_PRIVACY_ACCEPTED_UNTIL:
        return {"terms": terms, "privacy": PREVIOUS_PRIVACY_VERSION}
    return None


async def register_user(
    body: UserRegister,
    request: Request,
    response: Response,
    background_tasks: BackgroundTasks,
    db: AsyncSession,
) -> TokenResponse | RegisterResponse:
    """Dispatch to the legacy or the enumeration-safe registration flow."""
    await rate_limit(request, zone="auth")
    # Both flows (Codex 3d review): with acceptance required, a signup that does not
    # submit the current versions is refused here; the verified flow ALSO records them
    # at /auth/verify-email from whoever proves the address.
    from src.api.legal_acceptance import require_current_versions_at_signup
    require_current_versions_at_signup(body.accepted_terms_version,
                                       body.accepted_privacy_version)
    if settings.EMAIL_VERIFICATION_ENABLED:
        return await _register_user_verified(body, request, response, background_tasks, db)
    return await _register_user_legacy(body, request, response, background_tasks, db)


async def _register_user_legacy(
    body: UserRegister,
    request: Request,
    response: Response,
    background_tasks: BackgroundTasks,
    db: AsyncSession,
) -> TokenResponse:
    """Legacy flow (EMAIL_VERIFICATION_ENABLED off): create the account
    immediately and return session tokens (201). Behavior is unchanged from
    before the verification feature."""
    # Password AND name are REQUIRED in the legacy flow (all three are Optional on
    # the schema only to support the verified flow, which collects them at verify
    # time). Reject a missing one with 422 BEFORE any duplicate lookup / bcrypt /
    # insert, mirroring the password guard.
    if body.password is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Password is required.",
        )
    if body.first_name is None or body.last_name is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="First and last name are required.",
        )

    # Hash BEFORE any DB work, on both paths: the request holds no connection
    # while it waits for a hash slot, and the existing-email path burns the same
    # bcrypt cost as a real signup (A4 timing parity).
    async with password_work_slot("signup"):
        password_hash = await hash_password_async(body.password)

    # Check for duplicate — generic error (no user enumeration). The DB
    # UNIQUE(email_hmac) is the race-safe authority (IntegrityError catch below).
    existing = await db.execute(
        select(User).where(User.email_hmac == blind_index(body.email))
    )
    if existing.scalar_one_or_none():
        _logger.info(
            "register rejected: account already exists (fp=%s)",
            email_fingerprint(body.email),
        )
        await db.rollback()  # hold no connection while the notice waits on the broker
        await _notify_existing_account(body.email)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Registration failed. Please try again.",
        )

    referred_by_id = await _resolve_referrer_id(db, body.ref)
    referral_code = await _generate_referral_code(db)
    try:
        user = await _create_real_user(
            db,
            email=body.email,
            first_name=body.first_name,
            last_name=body.last_name,
            password_hash=password_hash,
            referred_by_id=referred_by_id,
            referral_code=referral_code,
        )
    except IntegrityError as exc:
        # A concurrent signup won the UNIQUE(email_hmac) race. Roll back and
        # return the SAME generic error as the duplicate branch (no enumeration).
        await db.rollback()
        fields = _integrity_error_fields(exc)
        _logger.warning(
            "register insert failed (IntegrityError): %s",
            fields or "no structured driver fields",
        )
        if _is_duplicate_email_violation(fields):
            await _notify_existing_account(body.email)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Registration failed. Please try again.",
        ) from None

    await _record_legal_acceptance(
        db, user.id, body.accepted_terms_version, body.accepted_privacy_version, "register"
    )
    # Fresh password-only session (H2-P5): amr=["pwd"], auth_time=now (default). The
    # session row commits WITH the account: a failure leaves neither, never an account
    # the client was told does not exist (a second connection after the commit could
    # be refused under load, answering 503 for a created account).
    fam = await stage_session(db, request, user.id, cg=0)  # a new account
    token, refresh = create_token_pair(user.id, amr=["pwd"], fam=fam, cg=0)
    await db.commit()
    audit_log(request, "register", user.id)
    background_tasks.add_task(_send_welcome_email, body.email)

    response.status_code = status.HTTP_201_CREATED
    return TokenResponse(access_token=token, refresh_token=refresh)


async def _register_user_verified(
    body: UserRegister,
    request: Request,
    response: Response,
    background_tasks: BackgroundTasks,
    db: AsyncSession,
) -> RegisterResponse:
    """Enumeration-safe flow (EMAIL_VERIFICATION_ENABLED on): NEVER reveal whether
    the email exists. Both paths return the SAME neutral 200 with NO tokens.

    Existing email -> 'you already have an account' email. New email -> stage a
    fresh pending_registrations row and email a verification link. The bcrypt
    burn is on BOTH paths so the status/body/message oracle is closed.

    TIMING NOTE (accepted residual): both paths burn bcrypt (the ~250ms dominant
    cost) and touch ONLY Postgres inline — the existing-account notice runs as a
    post-response BACKGROUND task (not awaited), so neither path blocks on Redis.
    That matters because Redis can be down while Postgres is up: awaiting the
    notice's once_per inline (the prior behavior) made the existing-email path
    HANG on a Redis outage while the new-email path returned fast — a real,
    outage-amplified timing oracle (Codex). The only remaining asymmetry is the
    new path's extra ~2ms Postgres insert, a stable sub-bcrypt constant; fully
    flattening it needs measured constant-time padding (tracked as a follow-up).
    """
    # The neutral 200 status (vs the legacy 201): set it on BOTH the existing and
    # the new path so they are identical.
    response.status_code = status.HTTP_200_OK
    # Timing parity: both paths burn one bcrypt, before any DB work.
    async with password_work_slot("signup"):
        await hash_password_async(_TIMING_DUMMY_PASSWORD)

    existing = await db.execute(
        select(User).where(User.email_hmac == blind_index(body.email))
    )
    if existing.scalar_one_or_none():
        _logger.info(
            "register (verify flow) rejected: account already exists (fp=%s)",
            email_fingerprint(body.email),
        )
        # Off the request path: scheduled AFTER the response is sent so its Redis
        # once_per + Celery enqueue can't add inline latency (and a Redis outage
        # can't stall the existing-email response). This branch returns (does not
        # raise), so the background task actually runs.
        background_tasks.add_task(_notify_existing_account, body.email)
        return RegisterResponse()  # neutral 200 — identical to the new-email path

    # New email: stage the signup as its OWN pending row (NOT a real users row,
    # and NOT an upsert). NO password, NO name, and NO referral are stored — ALL
    # of those are set at verify by whoever proves email control. Carrying the
    # password closed account pre-hijacking; carrying the NAME is what let an
    # attacker-initiated signup set a victim-verified account's display name, so
    # the name now also comes from the verifier (the columns are nullable as of
    # migration 076 and left NULL here). An attacker-supplied referral must never
    # benefit from a victim-verified account (the financial vector Codex flagged),
    # so it is dropped too. Independent rows per attempt mean an attacker
    # submitting this address lands in a SEPARATE row whose link is emailed to the
    # address owner; first verification wins via UNIQUE(users.email_hmac) and
    # siblings drop at verify.
    pending = PendingRegistration(
        id=str(uuid.uuid4()),
        email=body.email,  # @validates fills email_hmac
        expires_at=datetime.now(UTC) + timedelta(seconds=_VERIFY_TOKEN_EXPIRE_SECONDS),
        # email_dispatch_state='pending' + next_email_attempt_at=now() come from
        # the column server-defaults: the row IS the outbox. The verification
        # email is sent by the `dispatch_pending_verification_emails` beat (mints
        # the token + sends + records the outcome on this row), NOT enqueued from
        # the request path. That deliberately keeps Redis (the Celery broker)
        # OFF the signup path entirely: a `.delay()` here would be LOST if Redis
        # were down at signup time AND its connection-retry could perturb the
        # neutral-200 timing. With the DB row as the durable record, a signup
        # made during a Redis outage is simply drained and sent on the next beat
        # tick after Redis recovers. The per-address email-bomb guard also moves
        # to the dispatcher (a Postgres advisory lock over real sends), so it no
        # longer depends on Redis being up either.
    )
    db.add(pending)
    await db.commit()

    audit_log(request, "register_pending", None)
    return RegisterResponse()


async def verify_user_email(
    body: VerifyEmailRequest,
    request: Request,
    background_tasks: BackgroundTasks,
    db: AsyncSession,
) -> TokenResponse:
    """Redeem an email-verification link: validate the single-use token, create
    the real account from the pending row, and auto-login (mint session tokens).
    """
    await rate_limit(request, zone="auth")
    # Before the single-use token is touched: a refusal must not burn the link.
    from src.api.legal_acceptance import require_current_versions_at_signup
    require_current_versions_at_signup(body.accepted_terms_version,
                                       body.accepted_privacy_version)
    import jwt

    # Catch ONLY the JWT error -> generic 400. Any other exception (e.g. a
    # SECRET_KEY misconfiguration) must surface as 500, not be masked.
    try:
        payload = _decode_verify_token(body.token)
    except jwt.InvalidTokenError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid or expired verification link.",
        )

    pending_id: str = payload.get("sub", "")
    if not pending_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid or expired verification link.",
        )

    # A used (or expired) link costs no bcrypt: confirm the pending row is still
    # redeemable first, and end that read so the hash wait holds no connection.
    # The fresh read below stays the authority; concurrent clicks may each pay
    # one hash, and UNIQUE(users.email_hmac) still allows only one account.
    still_pending = (
        await db.execute(
            select(PendingRegistration.id).where(
                PendingRegistration.id == pending_id,
                PendingRegistration.expires_at > datetime.now(UTC),
            )
        )
    ).scalar_one_or_none()
    if still_pending is None:
        await _refuse_spent_link(db, pending_id)
    await db.rollback()
    # A refused request (503) has not touched the single-use link.
    async with password_work_slot("signup"):
        password_hash = await hash_password_async(body.new_password)

    now = datetime.now(UTC)
    res = await db.execute(
        select(PendingRegistration).where(
            PendingRegistration.id == pending_id,
            PendingRegistration.expires_at > now,
        )
    )
    pending = res.scalar_one_or_none()
    if pending is None:
        # Already redeemed (row deleted), expired, or never existed.
        # NOTE: no separate Redis single-use gate is needed. The token's `sub` is
        # THIS pending row; once a verify creates the account it deletes every
        # pending row for the address, so any later click of the same (or a
        # sibling) link finds no row and lands here. UNIQUE(users.email_hmac) is
        # the authority that prevents a second account under any race.
        await _refuse_spent_link(db, pending_id)

    # Capture the (decrypted) pending email/hmac BEFORE the create attempt — a
    # later rollback would expire the ORM object and a re-access could re-query/
    # fail. NOTE: neither the password NOR the name is read from the pending row;
    # both come from the request (set by whoever proves email control), which is
    # what closes pre-hijacking AND attacker-chosen display names.
    email = pending.email
    email_hmac = pending.email_hmac
    first_name = body.first_name
    last_name = body.last_name

    # No referral attribution in the verification flow: the pending row carries no
    # ref, so an attacker-supplied code can never credit a victim-verified account.
    referred_by_id = None
    referral_code = await _generate_referral_code(db)
    try:
        user = await _create_real_user(
            db,
            email=email,
            first_name=first_name,
            last_name=last_name,
            password_hash=password_hash,
            referred_by_id=referred_by_id,
            referral_code=referral_code,
            verified_from_pending_id=pending_id,
        )
    except IntegrityError as exc:
        await db.rollback()
        fields = _integrity_error_fields(exc)
        # Two redeems of THIS link at once: either unique index may fire first.
        same_link = (fields.get("sqlstate") == "23505"
                     and "verified_from_pending_id" in (fields.get("constraint_name") or ""))
        if not (same_link or _is_duplicate_email_violation(fields)):
            # NOT the users.email_hmac race (e.g. a referral_code unique
            # collision). Do NOT claim the email is verified or drop the pending
            # rows — surface it (the generic 500 handler returns a reference id).
            _logger.warning(
                "verify user-insert IntegrityError (non-duplicate): %s",
                fields or "no structured driver fields",
            )
            raise
        # A real account for this email already exists (a concurrent verify of a
        # sibling link won, or the user registered another way). Drop ALL pending
        # rows for the address and send them to login — never two accounts. Any valid
        # link proves control of the address, so saying it has an account is safe here.
        await db.execute(
            delete(PendingRegistration).where(PendingRegistration.email_hmac == email_hmac)
        )
        await db.commit()
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=_ALREADY_VERIFIED,
        ) from None

    # Drop every pending row for this address (this attempt + any siblings) in the
    # SAME transaction as the user insert, so a crash can't leave a real user AND
    # a redeemable pending row, and a sibling link can't mint a second session.
    await db.execute(
        delete(PendingRegistration).where(PendingRegistration.email_hmac == email_hmac)
    )
    # Taken from the verifier's request, never the pending row (see VerifyEmailRequest).
    await _record_legal_acceptance(
        db, user.id, body.accepted_terms_version, body.accepted_privacy_version,
        "verify_email",
    )
    # The session row commits with the account and the spent link (see the legacy flow).
    fam = await stage_session(db, request, user.id, cg=0)  # a new account
    token, refresh = create_token_pair(user.id, amr=["pwd"], fam=fam, cg=0)
    await db.commit()
    audit_log(request, "register_verified", user.id)
    background_tasks.add_task(_send_welcome_email, email)

    return TokenResponse(access_token=token, refresh_token=refresh)
