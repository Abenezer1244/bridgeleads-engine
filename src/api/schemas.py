import functools
import re
import unicodedata
import zoneinfo
from datetime import UTC, date, datetime, timedelta
from typing import Annotated, Any, Literal, TypedDict
from urllib.parse import urlparse

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    EmailStr,
    Field,
    field_validator,
    model_validator,
)

from src.config.constants import (
    HEARTBEAT_STALE_MINUTES,
    LEGAL_DOCUMENT_VERSIONS,
    STUCK_CHECK_STATUSES,
    STUCK_STARTED_AT_FALLBACK_MINUTES,
    WEBHOOK_EVENT_TYPES,
    ZOMBIE_UNSTARTED_MINUTES,
    BatchRunStatus,
    JobStatus,
    NotificationType,
)
from src.scrapers.king_tax_state import SOURCE as KING_TAX_SOURCE

# enrichment_data keys that are internal bookkeeping, never part of a customer response.
# owner_evidence: Snohomish shadow owner-of-record evidence (src/workers/
# snohomish_owner_evidence.py), measured before strict qualification is switched on.
INTERNAL_ENRICHMENT_KEYS = frozenset({"owner_evidence", "filing_rule", "king_lookup_waiting_since"})


def _public_enrichment(value: Any, *, tax_judged: bool = True) -> Any:
    """``value`` without internal keys (a new dict; anything else unchanged)."""
    if not isinstance(value, dict):
        return value
    # A King tax balance's payment status and stage are stored as of its scrape; the tax_*
    # response fields say what still holds today, so the stored ones are not shown beside them.
    hidden = INTERNAL_ENRICHMENT_KEYS | (
        {"payment_status", "tax_state"} if tax_judged and value.get("source") == KING_TAX_SOURCE else frozenset())
    if hidden & value.keys():
        return {k: v for k, v in value.items() if k not in hidden}
    return value

# ─── Auth ─────────────────────────────────────────────────────────────────────

def _validate_password_rules(v: str) -> str:
    """Shared password policy: min 10, max 72 chars.

    Single source of truth so UserRegister, PasswordChange, and the
    A3 reset flow (ResetPasswordRequest) enforce IDENTICAL rules — a
    reset must never be a back door around the registration policy.
    """
    if len(v) < 10:
        raise ValueError("Password must be at least 10 characters")
    if len(v) > 72:
        raise ValueError("Password must not exceed 72 characters")
    return v


# Display-name bounds. 120 code points is generous for any real name; the
# 255-byte cap guards the encrypted-column path against multi-byte abuse.
_NAME_MAX_CHARS = 120
_NAME_MAX_BYTES = 255
# Coarse pre-normalization bound so a pathological multi-MB string can't drive
# normalization/regex CPU before the precise checks run.
_NAME_RAW_MAX = 1000


def _validate_display_name(v: str | None) -> str | None:
    """Sanitize a self-entered display name. Single source of truth so
    registration (UserRegister) and edit (ProfileUpdate) enforce IDENTICAL
    rules. Returns None when empty after stripping — the column is never stored
    as "" and the greeting falls back cleanly to no personal identifier.

    Per the security review: NFC-normalize, collapse any run of Unicode
    whitespace (tabs/newlines/nbsp included) to a single ASCII space, then reject
    any remaining control/format char. After whitespace is collapsed, a leftover
    category-C char is a non-whitespace control (NUL/escape), a Unicode bidi
    override (U+202A-202E / U+2066-2069) or a zero-width/invisible formatter
    (U+200B/C/D, U+FEFF) — all UI-spoofing footguns with no display-name value.
    Length is bounded in both code points and UTF-8 bytes.
    """
    if v is None:
        return None
    if len(v) > _NAME_RAW_MAX:
        raise ValueError("Name is too long")
    v = unicodedata.normalize("NFC", v)
    v = re.sub(r"\s+", " ", v).strip()
    if not v:
        return None  # empty after strip => NULL, never stored as ""
    if any(unicodedata.category(ch).startswith("C") for ch in v):
        raise ValueError("Name contains disallowed characters")
    if len(v) > _NAME_MAX_CHARS:
        raise ValueError(f"Name must not exceed {_NAME_MAX_CHARS} characters")
    if len(v.encode("utf-8")) > _NAME_MAX_BYTES:
        raise ValueError("Name is too long")
    return v


def _validate_required_name(v: str | None, label: str) -> str:
    """Required variant of _validate_display_name for first/last name. Same
    sanitization + bounds, but blank/empty after normalization is a 422 (the
    field is mandatory) rather than None. Single source of truth so registration
    and the profile/gate edit enforce identical rules per field."""
    cleaned = _validate_display_name(v)
    if cleaned is None:
        raise ValueError(f"{label} is required")
    return cleaned


# A legal document version is its published "Last updated" date (YYYY-MM-DD).
_LEGAL_VERSION = r"^\d{4}-\d{2}-\d{2}$"


class LegalVersions(BaseModel):
    """The current published Terms / Privacy versions (GET /auth/config).

    Typed as Literals of LEGAL_DOCUMENT_VERSIONS so OpenAPI, and the frontend's
    generated types (regenerated and diff-checked in its CI), carry the exact
    values: a backend-only version bump then fails the frontend's typecheck
    instead of silently recording no acceptance. A RESPONSE model only, so a
    stale client can never get a 422 from it.
    """
    terms: Literal[LEGAL_DOCUMENT_VERSIONS["terms"]] = LEGAL_DOCUMENT_VERSIONS["terms"]  # type: ignore[valid-type]
    privacy: Literal[LEGAL_DOCUMENT_VERSIONS["privacy"]] = LEGAL_DOCUMENT_VERSIONS["privacy"]  # type: ignore[valid-type]


class AuthPasswordRules(BaseModel):
    min_length: int
    max_length: int
    placeholder: str


class AuthTrialInfo(BaseModel):
    days: int
    plan: str
    records_limit: int


class AuthConfigResponse(BaseModel):
    password: AuthPasswordRules
    trial: AuthTrialInfo
    email_verification_enabled: bool
    legal_versions: LegalVersions = Field(default_factory=LegalVersions)


class UserRegister(BaseModel):
    email: EmailStr
    # Optional because the registration flow depends on EMAIL_VERIFICATION_ENABLED:
    #   * legacy (off): the password is REQUIRED and creates the account now (the
    #     legacy handler rejects a missing password).
    #   * verified (on): the password is set at /auth/verify-email by whoever
    #     proves email control — it is NOT collected/stored at register (storing a
    #     register-time password is what enabled account pre-hijacking). Any value
    #     sent here in verified mode is ignored.
    password: str | None = None
    # Optional for the SAME reason as password: in the verified flow the first +
    # last name are collected at /auth/verify-email (by whoever proves email
    # control), NOT at register — so an attacker-initiated signup can't even set a
    # victim-verified account's display name. Legacy (flag off) still REQUIRES
    # both (the handler rejects a missing name, like it does a missing password).
    # When provided, each is sanitized + bounded through the SAME validator as the
    # profile edit so signup can't bypass the edit-time rules.
    first_name: str | None = None
    last_name: str | None = None
    # Sprint 7.3: optional referral code passed from the ?ref= URL
    # parameter. When present and valid, the new user gets linked to
    # the referrer and the referrer earns $20 credit on paid
    # conversion. Unknown/invalid codes are silently dropped — no
    # error to avoid leaking which codes exist.
    ref: str | None = None
    # The Terms / Privacy versions the person accepted (the published "Last
    # updated" dates). Recorded only in the LEGACY flow, and only when both equal
    # LEGAL_DOCUMENT_VERSIONS. In the verified flow acceptance is taken at
    # /auth/verify-email from whoever proves the address, never here. Optional
    # until every client sends them (compliance audit 2026-11, Phase 3).
    accepted_terms_version: str | None = Field(None, max_length=32, pattern=_LEGAL_VERSION)
    accepted_privacy_version: str | None = Field(None, max_length=32, pattern=_LEGAL_VERSION)

    @field_validator("password")
    @classmethod
    def password_validation(cls, v: str | None) -> str | None:
        # None is allowed at the schema layer (see field comment); the legacy
        # handler enforces presence. A provided password must meet the policy.
        if v is None:
            return None
        return _validate_password_rules(v)

    @field_validator("first_name")
    @classmethod
    def first_name_validation(cls, v: str | None) -> str | None:
        # None allowed at the schema layer (verified flow sets it at verify); the
        # legacy handler enforces presence. A provided value must meet the rules.
        if v is None:
            return None
        return _validate_required_name(v, "First name")

    @field_validator("last_name")
    @classmethod
    def last_name_validation(cls, v: str | None) -> str | None:
        if v is None:
            return None
        return _validate_required_name(v, "Last name")

    @field_validator("ref")
    @classmethod
    def ref_format(cls, v: str | None) -> str | None:
        if v is None or v == "" or len(v) > 64:
            return None  # bound raw input before normalization
        v = v.strip().upper()
        if len(v) > 16 or not v.isalnum():
            return None  # Silently drop malformed codes
        return v


class UserLogin(BaseModel):
    email: EmailStr
    # Bounded so a multi-MB body can't drive bcrypt CPU on the login path
    # (bcrypt only uses the first 72 bytes anyway).
    password: str = Field(max_length=72)


class PasswordChange(BaseModel):
    current_password: str = Field(max_length=72)  # bcrypt only uses first 72 bytes
    new_password: str

    @field_validator("new_password")
    @classmethod
    def password_min_length(cls, v: str) -> str:
        return _validate_password_rules(v)


class ForgotPasswordRequest(BaseModel):
    """A3: request a password-reset link. Body for POST /auth/forgot-password.

    Only the email is needed. The endpoint is enumeration-safe — it
    ALWAYS returns 200 regardless of whether this address has an
    account — so no other field is accepted or revealed here.
    """
    email: EmailStr


class ResetPasswordRequest(BaseModel):
    """A3: complete a password reset. Body for POST /auth/reset-password.

    `token` is the short-lived single-use reset JWT (aud=bridgeleads-reset)
    minted by /auth/forgot-password. `new_password` is validated against
    the SAME policy as registration/change-password via the shared
    validator so the reset path cannot weaken the password rules.
    """
    token: str = Field(max_length=4096)  # bound — a JWT is ~hundreds of bytes
    new_password: str

    @field_validator("new_password")
    @classmethod
    def password_policy(cls, v: str) -> str:
        return _validate_password_rules(v)


class MfaSetupResponse(BaseModel):
    """POST /auth/mfa/setup — returns the new TOTP secret (manual entry) and an
    otpauth:// provisioning URI for QR. Shown once; not yet enabled."""
    secret: str
    provisioning_uri: str


class MfaEnableRequest(BaseModel):
    """Confirm enrollment with a current TOTP code from the authenticator."""
    code: str = Field(min_length=6, max_length=10)


class MfaEnableResponse(BaseModel):
    """One-time backup codes, shown exactly once at enable time."""
    backup_codes: list[str]


class MfaDisableRequest(BaseModel):
    """Disabling MFA requires the password AND a second factor (TOTP or a
    backup code) — knowledge of the password alone must not remove MFA."""
    password: str = Field(max_length=72)
    # 6-digit TOTP or an 80-bit base32 backup code 'xxxx-xxxx-xxxx-xxxx' (19 chars).
    code: str = Field(min_length=6, max_length=32)


class MfaStatusResponse(BaseModel):
    enabled: bool


class MfaLoginRequest(BaseModel):
    """POST /auth/login/mfa — redeem the login MFA challenge. `mfa_token` is the
    short-lived challenge token returned by /auth/login when MFA is enabled;
    `code` is a 6-digit TOTP or an 80-bit base32 backup code."""
    mfa_token: str = Field(max_length=4096)  # bound — a JWT is ~hundreds of bytes
    code: str = Field(min_length=6, max_length=32)


class BreakGlassLoginRequest(BaseModel):
    """POST /auth/login/break-glass — redeem an operator-issued break-glass code.
    Reuses the /auth/login challenge token; `code` is a 128-bit 'bg-' code which
    renders as 35 chars ('bg-' + 26 base32 chars grouped by dashes), so it needs a
    larger cap than MfaLoginRequest's 32 (Codex)."""
    mfa_token: str = Field(max_length=4096)
    code: str = Field(min_length=6, max_length=64)


class LegalDocumentStatus(BaseModel):
    current: str
    accepted: bool


class LegalStatusResponse(BaseModel):
    """GET /auth/legal: whether this account has accepted the current versions."""
    required: bool
    terms: LegalDocumentStatus
    privacy: LegalDocumentStatus


class LegalAcceptRequest(BaseModel):
    """POST /auth/legal/accept: the versions the dialog showed. Recorded only when they
    are exactly the current ones; otherwise 409 legal_version_changed."""
    model_config = ConfigDict(extra="forbid")
    accepted_terms_version: str = Field(max_length=32, pattern=_LEGAL_VERSION)
    accepted_privacy_version: str = Field(max_length=32, pattern=_LEGAL_VERSION)


class UserResponse(BaseModel):
    id: str
    email: str
    # First + last name. None for legacy users created before the required-name
    # gate; the greeting uses first_name and NEVER derives a name from the email.
    # profile_complete is the SERVER-OWNED truth the frontend gate keys on (so the
    # "both names present" rule lives in one place and can't drift).
    first_name: str | None = None
    last_name: str | None = None
    profile_complete: bool = False
    plan: str
    records_used: int
    records_limit: int
    is_admin: bool = False
    trial_ends_at: datetime | None = None
    is_trial: bool = False
    trial_days_remaining: int | None = None
    notification_prefs: dict[str, bool] = {}
    created_at: datetime
    # IANA zone id the user picked; None = never set (the FE suggests the browser's).
    timezone: str | None = None
    # Version of the user's profile photo, or None for no photo (show initials).
    # Fetch the image from GET /auth/avatar?v=<this>; a new upload gets a new
    # version, so a cached photo can never outlive its replacement.
    avatar_version: str | None = None
    # Account deletion: NULL, or pending (restorable until deletion_purge_after),
    # purging or deleted. While set, every route but GET /auth/me and
    # POST /auth/account/restore answers 403.
    deletion_state: str | None = None
    deletion_purge_after: datetime | None = None

    model_config = {"from_attributes": True}

    def model_post_init(self, __context: Any) -> None:
        # Server-owned profile-complete rule: both names present and non-blank.
        # Strip so a whitespace-only value that slipped in via any non-validated
        # path (manual/import) does NOT read as complete (Codex hardening).
        self.profile_complete = bool(
            (self.first_name or "").strip() and (self.last_name or "").strip()
        )
        if self.trial_ends_at:
            now = datetime.now(UTC)
            ends = self.trial_ends_at if self.trial_ends_at.tzinfo else self.trial_ends_at.replace(tzinfo=UTC)
            remaining = (ends - now).total_seconds()
            if remaining > 0:
                self.is_trial = True
                self.trial_days_remaining = max(0, int(remaining / 86400))


class ProfileUpdate(BaseModel):
    """Editable profile fields — used by BOTH Settings>Account and the
    required-name gate. first_name + last_name are REQUIRED (non-empty after
    sanitization) so this endpoint is how an incomplete-profile user satisfies
    the gate. Sanitized through the SAME validator as registration. extra='forbid'
    so a caller cannot smuggle other user columns (plan, records_limit,
    is_admin, ...) through the profile endpoint."""

    first_name: str
    last_name: str

    model_config = {"extra": "forbid"}

    @field_validator("first_name")
    @classmethod
    def first_name_validation(cls, v: str) -> str:
        return _validate_required_name(v, "First name")

    @field_validator("last_name")
    @classmethod
    def last_name_validation(cls, v: str) -> str:
        return _validate_required_name(v, "Last name")

    # Optional so the required-name gate (names only) keeps working. Omitted =
    # unchanged; null = cleared; otherwise it must be a real IANA zone id.
    timezone: str | None = None

    @field_validator("timezone")
    @classmethod
    def timezone_validation(cls, v: str | None) -> str | None:
        if v is None:
            return None
        if v not in _iana_zones():
            raise ValueError("Choose a timezone from the list.")
        return v


@functools.cache
def _iana_zones() -> frozenset[str]:
    """Valid IANA zone ids (from the pinned tzdata package), fixed per process."""
    return frozenset(zoneinfo.available_timezones())


class SessionResponse(BaseModel):
    """One signed-in device (Settings > Security). `id` is only for signing it
    out; `user_agent` is what that browser reported (display only). No IP."""
    id: str
    user_agent: str | None = None
    created_at: datetime
    last_seen_at: datetime
    current: bool = False

    model_config = {"from_attributes": True}


class AccountRestoreRequest(BaseModel):
    """Cancel a pending account deletion: the same step-up as requesting it."""
    current_password: str = Field(min_length=1, max_length=128)
    mfa_code: str | None = Field(default=None, max_length=32)

    model_config = {"extra": "forbid"}


class AccountDeleteRequest(AccountRestoreRequest):
    """Schedule the account for deletion. `confirm_email` is the typed confirmation:
    it must be the account's own address."""
    confirm_email: str = Field(min_length=1, max_length=254)


class AccountDeletionResponse(BaseModel):
    """When the account will be purged unless it is restored first."""
    purge_after: datetime


class AccountExportRequest(AccountRestoreRequest):
    """Ask for a ZIP of this account's data: the same step-up as deleting it."""


class AccountExportResponse(BaseModel):
    """The account's latest data export. `status`: pending | building | ready | failed |
    expired. `last_error` (failed only): deletion_requested | too_large | build_failed |
    upload_failed. `next_allowed_at`: when another export may be requested (one per
    24 h; a failed one does not count)."""
    id: str
    status: str
    requested_at: datetime
    ready_at: datetime | None = None
    expires_at: datetime | None = None
    size_bytes: int | None = None
    last_error: str | None = None
    next_allowed_at: datetime


class AccountExportUrlResponse(BaseModel):
    """A one-minute download link for a ready export."""
    url: str


class EmailChangeRequest(BaseModel):
    """Start an email change: the new address, re-proved by the current password
    and, when two-factor is on, a TOTP or backup code."""
    new_email: EmailStr = Field(max_length=254)
    current_password: str = Field(min_length=1, max_length=128)
    mfa_code: str | None = Field(default=None, max_length=32)

    model_config = {"extra": "forbid"}


class EmailChangeConfirm(BaseModel):
    token: str = Field(min_length=1, max_length=2048)

    model_config = {"extra": "forbid"}


class SecurityEventResponse(BaseModel):
    """One entry of the user's own recent security activity. Deliberately only
    the event name and time: audit rows also hold ip/path/detail, which are
    operator forensics and never leave the server."""
    event: str
    created_at: datetime

    model_config = {"from_attributes": True}


class NotificationPrefsUpdate(BaseModel):
    """Allowlisted notification toggles. Every field is optional so the client
    can send a partial update; unknown keys are rejected (extra='forbid') so a
    caller can't stuff arbitrary data into the JSON column."""

    job_completed: bool | None = None
    job_failed: bool | None = None
    new_records: bool | None = None
    usage_alert: bool | None = None
    payment_failed: bool | None = None
    late_delivery: bool | None = None

    model_config = {"extra": "forbid"}


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str | None = None
    token_type: str = "bearer"
    expires_in: int = 3600


class RegisterResponse(BaseModel):
    """POST /auth/register response when EMAIL_VERIFICATION_ENABLED is on.

    Enumeration-safe: the SAME neutral body is returned whether the email is new
    (a verification link was sent) or already registered (a 'you already have an
    account' note was sent). No tokens — the account is created only after the
    verification link is redeemed at /auth/verify-email. `verification_required`
    lets the frontend show a 'check your email' screen instead of logging in."""
    message: str = "Check your email to finish creating your account."
    verification_required: bool = True


class VerifyEmailRequest(BaseModel):
    """POST /auth/verify-email — redeem the emailed verification link.

    `token` is the short-lived single-use verification JWT (aud=bridgeleads-verify)
    minted by /auth/register. `new_password` AND the first/last name are set HERE,
    by whoever proves control of the email — NOT at register — so an attacker-
    initiated signup that the address owner confirms cannot end up with an
    attacker-known password OR an attacker-chosen display name. Names + password
    are validated against the SAME policies as registration."""
    token: str = Field(max_length=4096)  # bound — a JWT is ~hundreds of bytes
    new_password: str
    first_name: str
    last_name: str
    # Accepted here, by the verifier, for the same reason as the name and password:
    # an attacker-initiated signup must not accept the Terms on the owner's behalf.
    accepted_terms_version: str | None = Field(None, max_length=32, pattern=_LEGAL_VERSION)
    accepted_privacy_version: str | None = Field(None, max_length=32, pattern=_LEGAL_VERSION)

    @field_validator("new_password")
    @classmethod
    def password_policy(cls, v: str) -> str:
        return _validate_password_rules(v)

    @field_validator("first_name")
    @classmethod
    def first_name_policy(cls, v: str) -> str:
        return _validate_required_name(v, "First name")

    @field_validator("last_name")
    @classmethod
    def last_name_policy(cls, v: str) -> str:
        return _validate_required_name(v, "Last name")


class LoginResponse(BaseModel):
    """POST /auth/login (and /auth/login/mfa) response. Two mutually exclusive
    shapes, discriminated by `mfa_required`:
    - mfa_required=False → login complete: access_token + refresh_token are
      ALWAYS populated. This is the only shape a non-MFA account ever sees, so
      the prior no-MFA runtime contract is unchanged.
    - mfa_required=True → password OK but MFA enabled: access_token/refresh_token
      are null and a short-lived mfa_token is returned to redeem at
      POST /auth/login/mfa.
    The fields are Optional (vs TokenResponse's required access_token) only to
    model the challenge shape — clients must branch on mfa_required."""
    access_token: str | None = None
    refresh_token: str | None = None
    token_type: str = "bearer"
    expires_in: int = 3600
    mfa_required: bool = False
    mfa_token: str | None = None


class LogoutRequest(BaseModel):
    """Optional body for POST /auth/logout: the session's refresh token, so
    logout still ends the session after its 1-hour access token has expired."""
    model_config = {"extra": "forbid"}

    refresh_token: str | None = Field(default=None, max_length=4096)


class ReauthRequest(BaseModel):
    """The current password, re-proven before an action that mints a long-lived
    credential or changes how the account authenticates (audit 2026-09-25, A-2/A-4).
    A stolen one-hour session must not be able to turn itself into a permanent key
    or a second factor the owner does not hold."""
    model_config = {"extra": "forbid"}

    current_password: str = Field(min_length=1, max_length=72)


class ApiKeyResponse(BaseModel):
    api_key: str  # Raw key — shown once, then lost


# ─── Scoped API keys (src/api/routes/api_keys.py) ────────────────────────────
# Bounds are the wire limits, checked before the password is; the business rules
# (allowed scopes, printable name, future expiry) live in src/api/public_keys.py.

class ApiKeyCreateRequest(BaseModel):
    model_config = {"extra": "forbid"}

    name: str = Field(min_length=1, max_length=64)
    scopes: list[str] = Field(min_length=1, max_length=16)
    expires_at: datetime | None = None
    current_password: str = Field(min_length=1, max_length=72)

    @field_validator("scopes")
    @classmethod
    def _short_scopes(cls, v: list[str]) -> list[str]:
        if any(len(x) > 32 for x in v):
            raise ValueError("unknown scope")
        return v


class ApiKeyItem(BaseModel):
    id: str
    name: str
    prefix: str          # blk_live_<key_id>: enough to recognise a key, useless without the secret
    scopes: list[str]
    status: Literal["active", "revoked", "superseded", "expired"]
    created_at: datetime
    last_used_at: datetime | None
    expires_at: datetime | None
    revoked_at: datetime | None


class ApiKeyListResponse(BaseModel):
    data: list[ApiKeyItem]
    has_more: bool
    next_cursor: str | None
    # False when the plan does not include API access: active keys are then refused.
    api_access_enabled: bool


class ApiKeyIssuedResponse(BaseModel):
    key: ApiKeyItem
    token: str  # the whole key, shown once, never stored


# ─── Webhook endpoints (src/api/routes/webhook_endpoints.py) ─────────────────

WebhookEventType = Literal[WEBHOOK_EVENT_TYPES]
WebhookEventTypes = Annotated[
    list[WebhookEventType], Field(min_length=1, max_length=len(WEBHOOK_EVENT_TYPES)),
    AfterValidator(lambda v: sorted(set(v)))]


def _clean_description(v: str | None) -> str | None:
    v = " ".join((v or "").split())
    if not v.isprintable():
        raise ValueError("must be printable text")
    return v or None


WebhookDescription = Annotated[str | None, Field(max_length=120), AfterValidator(_clean_description)]


class WebhookEndpointFields(BaseModel):
    model_config = {"extra": "forbid"}

    url: str = Field(min_length=1, max_length=2000)
    event_types: WebhookEventTypes
    description: WebhookDescription = None


class WebhookEndpointCreateRequest(WebhookEndpointFields):
    current_password: str = Field(min_length=1, max_length=72)


class WebhookEndpointUpdateRequest(BaseModel):
    """Only what is sent changes."""
    model_config = {"extra": "forbid"}

    event_types: WebhookEventTypes | None = None
    description: WebhookDescription = None
    enabled: bool | None = None

    @model_validator(mode="after")
    def _something_to_change(self):
        if not self.model_fields_set:
            raise ValueError("send at least one field")
        if any(f in self.model_fields_set and getattr(self, f) is None for f in ("event_types", "enabled")):
            raise ValueError("event_types and enabled cannot be null")
        return self


class WebhookEndpointVerifyRequest(BaseModel):
    model_config = {"extra": "forbid"}

    code: str = Field(min_length=1, max_length=64)


class WebhookEndpointItem(BaseModel):
    id: str
    # Scheme and host only: the path can hold a credential. Null if it cannot be read.
    url_origin: str | None
    description: str | None
    event_types: list[str]
    enabled: bool
    disabled_reason: str | None  # unverified | user | gone (answered 410) | failing (3 days of failures)
    verified_at: datetime | None  # null: only tests are sent, and it cannot be switched on
    failing_since: datetime | None
    previous_secret_expires_at: datetime | None  # until then both secrets sign
    created_at: datetime


class WebhookEndpointListResponse(BaseModel):
    data: list[WebhookEndpointItem]
    max_endpoints: int
    webhooks_enabled: bool  # false: nothing is sent, and none can be added


class WebhookEndpointIssuedResponse(BaseModel):
    endpoint: WebhookEndpointItem
    secret: str  # shown once


WebhookDeliveryStatus = Literal["pending", "sending", "delivered", "exhausted", "cancelled"]


class WebhookDeliveryItem(BaseModel):
    id: str
    event_id: str  # the webhook-id header: the same on every attempt
    event_type: str
    # sending: being attempted now. exhausted: no attempt left, or answered 410.
    status: WebhookDeliveryStatus
    attempts: int  # since the manual retry, if there was one
    last_status_code: int | None
    last_error: str | None  # a short code, never the receiver's text
    next_attempt_at: datetime | None  # pending only
    delivered_at: datetime | None
    retried_at: datetime | None  # when it was retried by hand: once per delivery
    created_at: datetime


class WebhookDeliveryListResponse(BaseModel):
    """Newest first. Kept 30 days, or until the endpoint is deleted."""
    data: list[WebhookDeliveryItem]
    has_more: bool
    next_cursor: str | None


class WebhookDeliveryDetail(WebhookDeliveryItem):
    # What its requests carry, except a test's verification_code, which is never shown. A
    # cancelled delivery may have sent none.
    body: str


# ─── Scraper Configs ──────────────────────────────────────────────────────────

class ScheduleConfig(BaseModel):
    frequency: str = Field(default="manual", max_length=16)      # manual | daily | weekly | monthly
    run_at_hour: int = Field(default=6, ge=0, le=23)             # UTC
    run_at_minute: int = Field(default=0, ge=0, le=59)
    # Day selectors for recurring schedules. run_at_weekday applies ONLY to
    # frequency="weekly", run_at_day_of_month ONLY to "monthly" (both ignored
    # otherwise). CONTRACT: run_at_weekday is 0=Monday .. 6=Sunday — it matches
    # Python's datetime.weekday(), NOT JS getDay() (the frontend select must map
    # its labels to this, it must not send getDay() raw). Defaults (0=Monday,
    # 1st) reproduce the pre-picker hardcoded behavior, so configs saved before
    # these fields existed keep firing Monday / the 1st with no migration.
    # day_of_month accepts 1..31; the dispatcher clamps to the month's last day,
    # so "31" fires on the last day of short months (Feb -> 28/29).
    run_at_weekday: int = Field(
        default=0, ge=0, le=6,
        description="Weekly only. 0=Monday .. 6=Sunday (matches Python datetime.weekday()). "
                    "Frontend must map its day labels to this; do NOT send JS Date.getDay().",
    )
    run_at_day_of_month: int = Field(
        default=1, ge=1, le=31,
        description="Monthly only. 1..31; the dispatcher clamps to the month's last day, "
                    "so 31 fires on the last day of short months (Feb -> 28/29).",
    )
    date_range_mode: str = Field(default="rolling_90", max_length=24)  # rolling_90 | custom | since_last_run
    date_from: str | None = Field(default=None, max_length=32)   # ISO date string
    date_to: str | None = Field(default=None, max_length=32)

    @field_validator("frequency")
    @classmethod
    def known_frequency(cls, v: str) -> str:
        # A typo'd frequency ("dailyx") would persist and silently never fire
        # (both dispatchers skip anything that isn't an exact known value) —
        # reject at the boundary instead (Codex P2). date_range_mode stays
        # advisory for back-compat (legacy stored values exist).
        v = v.strip().lower()
        if v not in {"manual", "daily", "weekly", "monthly"}:
            raise ValueError("frequency must be manual, daily, weekly, or monthly")
        return v

    @model_validator(mode="after")
    def validate_custom_range(self) -> "ScheduleConfig":
        # Reject a backwards custom window at SAVE time (Codex) so the user gets a
        # clear error instead of a silently-wrong scrape. The worker's
        # _ordered_window is the belt for legacy / direct-DB rows; this is the
        # suspenders. Only enforced when mode is custom AND both dates parse —
        # a half-filled form falls back to rolling_90 downstream, not an error.
        if self.date_range_mode == "custom" and self.date_from and self.date_to:
            d0 = _parse_schedule_date(self.date_from)
            d1 = _parse_schedule_date(self.date_to)
            if d0 and d1 and d0 > d1:
                raise ValueError("date_from must be on or before date_to")
        return self


def _parse_schedule_date(value: str) -> date | None:
    """Parse a schedule date string (ISO YYYY-MM-DD or US MM/DD/YYYY) to a date.

    Returns None when it can't be parsed — the caller treats that as "can't
    compare", not as an error, so a malformed string is left to the worker's
    normalizer rather than blocking the save on a format technicality.
    """
    value = value.strip()
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%m-%d-%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(value[:10], fmt).date()
        except ValueError:
            continue
    return None


def _validate_https_webhook_url(v: str | None) -> str | None:
    """Structural validation only — HTTPS scheme + a real host + length.
    The authoritative SSRF check (DNS resolution against blocked IP ranges)
    runs in the worker via validate_outbound_webhook() immediately before the
    POST, so a config save never depends on live DNS and a host that rebinds
    after save is still caught."""
    if v is None or v == "":
        return None
    if len(v) > 2000:
        raise ValueError("webhook url too long (max 2000 chars)")
    parsed = urlparse(v)
    if parsed.scheme != "https":
        raise ValueError("webhook url must use https://")
    if not parsed.hostname:
        raise ValueError("webhook url must include a host")
    if is_masked_webhook_url(v):
        # A redacted readback that could not be matched to the stored URL
        # (copied into a new scraper, or edited): never persist it.
        raise ValueError("re-enter the full webhook URL")
    return v


# Destination URLs a response never returns in full: an unsigned webhook (e.g. a
# Zapier catch-hook) treats the URL itself as the credential.
WEBHOOK_URL_FIELDS: tuple[str, ...] = ("webhook_url", "dialer_webhook_url")
# Raw "<" and ">" are not legal in a URL (RFC 3986 requires them percent-encoded),
# so no real destination can ever equal a mask; a real "/%3Chidden%3E" differs.
_WEBHOOK_URL_MASK_PATH = "/<hidden>"
_UNPARSEABLE_URL_MASK = "https://invalid" + _WEBHOOK_URL_MASK_PATH


def mask_webhook_url(url: str | None) -> str | None:
    """Readback form of a stored webhook URL: scheme + host[:port] + "/<hidden>".

    Deterministic, so a PATCH that echoes it back unchanged can be recognised
    and the stored URL kept (_merge_deliver). Userinfo, path, query and
    fragment are dropped. Residual disclosure: the hostname stays visible.
    Never raises: one malformed legacy value must not break a scraper list or
    an account export.
    """
    if not url:
        return url
    try:
        parsed = urlparse(url)
        host = parsed.hostname
        try:
            port = parsed.port
        except ValueError:
            port = None
    except ValueError:
        return _UNPARSEABLE_URL_MASK
    if not host:
        return _UNPARSEABLE_URL_MASK
    if ":" in host:
        host = f"[{host}]"
    scheme = parsed.scheme if parsed.scheme in ("http", "https") else "https"
    return f"{scheme}://{host}{f':{port}' if port else ''}{_WEBHOOK_URL_MASK_PATH}"


def is_masked_webhook_url(url: str) -> bool:
    return urlparse(url).path == _WEBHOOK_URL_MASK_PATH


def redact_deliver(deliver: dict) -> dict:
    """A copy of a stored deliver dict with write-only secrets dropped and
    destination URLs masked — the shape any user-facing readback may carry."""
    out = {k: v for k, v in deliver.items() if k not in DELIVER_SECRET_FIELDS}
    for f in WEBHOOK_URL_FIELDS:
        if f in out:
            out[f] = mask_webhook_url(out[f])
    return out


def _validate_webhook_secret(v: str | None) -> str | None:
    if v is None or v == "":
        return None
    if len(v) < 24:
        raise ValueError("webhook secret must be at least 24 characters")
    if len(v) > 256:
        raise ValueError("webhook secret too long (max 256 chars)")
    return v


class DeliverConfig(BaseModel):
    emails: list[EmailStr] = Field(default_factory=list, max_length=10)
    formats: list[str] = Field(default=["csv"], max_length=5)  # csv | excel | json (one or more)
    webhook_url: str | None = None
    # Sprint 6.5: optional HMAC-SHA256 shared secret. When set, every
    # webhook POST carries an `X-BridgeLeads-Signature` header and
    # `signature` field that the consumer can verify against the secret
    # using sha256(secret, canonical_json_payload). Empty = unsigned
    # (relies on URL secrecy alone). Min 24 chars when set.
    webhook_secret: str | None = None
    # Phase 5: generic "push to any dialer". SEPARATE from webhook_url — this
    # pushes dialer-ready LEAD ROWS (valid phone + not-DNC) to the user's dialer
    # / Zapier catch-hook, not a job summary. Its own secret (no fallback to
    # webhook_secret). Same HTTPS + SSRF-at-send-time guarantees.
    dialer_webhook_url: str | None = None
    dialer_webhook_secret: str | None = None
    # Thread 3: which dialer connector handles the push. None = the shipped
    # generic webhook/Zapier connector. Validated against the server-side
    # allowlist so an arbitrary string can never reach connector dispatch.
    dialer_type: str | None = None
    # Thread 3: PhoneBurner native connector credentials (used when
    # dialer_type == "phoneburner"). The access token is a secret — write-only in
    # responses (redacted in ScraperConfigResponse, like the HMAC secrets).
    phoneburner_access_token: str | None = None
    phoneburner_owner_id: str | None = None
    # Lead CSV/Excel header layout (src/utils/lead_export.py LAYOUT_*). None = "not
    # sent": a create stamps crm_v1 and an edit KEEPS the stored value, so saving an
    # existing scraper from a client that doesn't know this field can never switch
    # the headers a customer's importer is mapped to. A stored None reads legacy_v1.
    csv_layout: Literal["legacy_v1", "crm_v1"] | None = None

    @field_validator("dialer_type")
    @classmethod
    def dialer_type_allowlisted(cls, v: str | None) -> str | None:
        if v is None:
            return None
        from src.config.constants import REGISTERED_DIALER_VENDOR_IDS
        if v not in REGISTERED_DIALER_VENDOR_IDS:
            raise ValueError(f"Unknown dialer_type: {v!r}")
        return v

    @field_validator("phoneburner_access_token")
    @classmethod
    def validate_pb_token(cls, v: str | None) -> str | None:
        if v is None:
            return None
        if not v.strip() or len(v) > 4096 or any(c in v for c in "\r\n\t"):
            raise ValueError("phoneburner_access_token is empty or malformed")
        return v

    @field_validator("phoneburner_owner_id")
    @classmethod
    def validate_pb_owner(cls, v: str | None) -> str | None:
        if v is None:
            return None
        s = str(v).strip()
        if not s or len(s) > 64 or any(c in s for c in "\r\n\t"):
            raise ValueError("phoneburner_owner_id is empty or malformed")
        return s

    @field_validator("emails")
    @classmethod
    def limit_recipients(cls, v: list) -> list:
        if len(v) > 10:
            raise ValueError("Maximum 10 delivery email addresses")
        return v

    @field_validator("formats")
    @classmethod
    def bound_formats(cls, v: list[str]) -> list[str]:
        # Allowlist the formats DataExporter.export() can actually produce.
        # A length-only check let an unsupported value ("pdf", typo) persist
        # on the config and then crash EVERY scrape later at export time with
        # `ValueError: Unsupported export format` (Codex). Reject at save time
        # instead, against the shared SUPPORTED_EXPORT_FORMATS set (case-
        # insensitive). An empty list is normalized to the default so the API
        # readback can't show `[]` while the worker silently exports CSV.
        from src.config.constants import DEFAULT_EXPORT_FORMAT, SUPPORTED_EXPORT_FORMATS
        if not v:
            return [DEFAULT_EXPORT_FORMAT]
        for f in v:
            if len(f) > 16 or f.lower() not in SUPPORTED_EXPORT_FORMATS:
                raise ValueError(f"unsupported export format: {f!r}")
        return v

    @field_validator("webhook_url", "dialer_webhook_url")
    @classmethod
    def webhook_url_format(cls, v: str | None) -> str | None:
        return _validate_https_webhook_url(v)

    @field_validator("webhook_secret", "dialer_webhook_secret")
    @classmethod
    def webhook_secret_length(cls, v: str | None) -> str | None:
        return _validate_webhook_secret(v)

    @model_validator(mode="after")
    def require_connector_credentials(self) -> "DeliverConfig":
        # Reject an unusable native-dialer config up front (Codex) rather than
        # accepting it and failing every job's contacts later in the outbox.
        if self.dialer_type == "phoneburner":
            if not self.phoneburner_access_token or not self.phoneburner_owner_id:
                raise ValueError(
                    "dialer_type 'phoneburner' requires phoneburner_access_token "
                    "and phoneburner_owner_id"
                )
        return self


class FieldsConfig(BaseModel):
    party_name: bool = True
    parcel_id: bool = True
    property_address: bool = True
    mailing_address: bool = True
    heirs: bool = True
    legal_description: bool = False
    date_recorded: bool = True

    model_config = {"extra": "forbid"}


class EnrichmentConfig(BaseModel):
    property_lookup: bool = True
    skip_tracing: bool = False


# TypedDict shapes for the same configs as stored in JSON columns on the
# ScraperConfig ORM row. The Pydantic models above validate inputs at the
# API boundary; workers and the scheduler read the persisted dicts and
# need static type help to spot typos like config.schedule.get("date_rage_mode").
# total=False because each call site reads a different subset and missing
# keys are expected (the readers default via .get(key, fallback)).
class FieldsConfigDict(TypedDict, total=False):
    party_name: bool
    parcel_id: bool
    property_address: bool
    mailing_address: bool
    heirs: bool
    legal_description: bool
    date_recorded: bool


class EnrichmentConfigDict(TypedDict, total=False):
    property_lookup: bool
    skip_tracing: bool


class ScheduleConfigDict(TypedDict, total=False):
    frequency: str           # one of: manual, daily, weekly, monthly
    run_at_hour: int
    run_at_minute: int
    run_at_weekday: int      # 0=Mon..6=Sun, weekly only (see ScheduleConfig)
    run_at_day_of_month: int  # 1..31 (clamped to month length), monthly only
    date_range_mode: str     # one of: rolling_90, custom, since_last_run
    date_from: str | None
    date_to: str | None


class DeliverConfigDict(TypedDict, total=False):
    emails: list[str]
    formats: list[str]       # subset of: csv, excel, json
    webhook_url: str | None
    webhook_secret: str | None
    dialer_webhook_url: str | None       # Phase 5: generic dialer push
    dialer_webhook_secret: str | None
    dialer_type: str | None              # Thread 3: dialer connector id (None = generic)
    phoneburner_access_token: str | None  # Thread 3: PhoneBurner OAuth token (write-only)
    phoneburner_owner_id: str | None
    csv_layout: str | None               # legacy_v1 | crm_v1 (missing/None = legacy_v1)


class ScraperConfigCreate(BaseModel):
    name: str = Field(max_length=120)
    county: str = Field(max_length=64)
    state: str = Field(max_length=16)
    record_type: str = Field(max_length=64)
    fields: FieldsConfig = FieldsConfig()
    enrichment: EnrichmentConfig = EnrichmentConfig()
    schedule: ScheduleConfig = ScheduleConfig()
    deliver: DeliverConfig = DeliverConfig()
    # Sprint 4: skip trace opt-in. Default False to avoid accidental
    # charges. Backend rejects with 402 if the user's plan is 'starter'.
    skip_trace_enabled: bool = False
    # Phase 2b: optional pre-foreclosure document-type selection. SHAPE ONLY
    # here — the canonical-value + per-county availability check lives in the
    # route (so we don't import scraper code into schemas). None = legacy/full
    # output; a non-empty list narrows. Bounded to prevent abuse.
    doc_types: list[str] | None = Field(default=None, max_length=10)
    # Phase 3: probate living-owner Transfer-on-Death toggle. None/omitted on a NEW
    # probate config resolves to False (exclude) at the route; True opts in. Only
    # meaningful for record_type=='probate' (route 422s it otherwise).
    include_living_owner_tod: bool | None = None

    @field_validator("state")
    @classmethod
    def state_uppercase(cls, v: str) -> str:
        v = v.strip().upper()
        if len(v) != 2:
            raise ValueError("state must be a 2-letter code")
        return v

    @field_validator("county", "record_type")
    @classmethod
    def lowercase_slugs(cls, v: str) -> str:
        return v.lower().strip()


class ConfigRunEligibilityResponse(BaseModel):
    """May this scraper start a run (``src.api.config_eligibility``).

    The same evaluator decides POST /jobs, and the codes are listed in the order
    that gate refuses, so the reason shown is the refusal the user would get.
    ``config_inactive`` is the exception: it is reported only here, since POST
    /jobs answers an inactive scraper with a plain 404.
    """

    can_run: bool
    code: Literal[
        "config_inactive", "run_in_flight", "not_entitled",
        "frozen", "ended", "over_limit",
    ] | None = None
    message: str | None = None
    # When the block lifts by itself: over_limit (null if the quota will not
    # reset). Null for every other code.
    resumes_at: datetime | None = None
    # The job holding the run slot (run_in_flight only; null if it just ended).
    job_id: str | None = None
    # The entitlement rule broken (not_entitled only); the same code the 402's
    # ``detail.code`` carries, e.g. "record_type" or "county_limit".
    violation_code: str | None = None
    model_config = {"from_attributes": True}

    @model_validator(mode="after")
    def _consistent(self) -> "ConfigRunEligibilityResponse":
        extras = (self.code, self.message, self.resumes_at, self.job_id, self.violation_code)
        if self.can_run:
            if any(v is not None for v in extras):
                raise ValueError("a runnable scraper carries no reason")
            return self
        if self.code is None or not self.message:
            raise ValueError("a refusal carries a code and a message")
        if self.resumes_at is not None and self.code != "over_limit":
            raise ValueError("only over_limit resumes by itself")
        if self.job_id is not None and self.code != "run_in_flight":
            raise ValueError("only run_in_flight names a job")
        if (self.violation_code is not None) != (self.code == "not_entitled"):
            raise ValueError("violation_code is set exactly when not_entitled")
        return self


# ─── 402 bodies (POST /jobs, POST /batches) ──────────────────────────────────
# A route declares every 402 shape it can return, as an anyOf. A run refusal
# also satisfies the plain shape (both have a string detail): tell them apart by
# the presence of `code`. Kept anyOf on purpose; exclusivity would need
# additionalProperties: false, which breaks a client the day a key is added.


class RunRefusalResponse(BaseModel):
    """A run refused by the account rule
    (``src.api.errors``). ``detail`` is the same sentence this 402 has always
    carried; ``code`` and ``resumes_at`` were ADDED beside it, and more
    top-level keys may be added, so ignore keys you do not know."""

    detail: str
    code: Literal["frozen", "ended", "over_limit"]
    # When the block lifts by itself: over_limit (the quota reset; null if the
    # term ends first). Else null.
    resumes_at: datetime | None


class EntitlementRefusalDetail(BaseModel):
    code: str
    title: str
    message: str


class EntitlementRefusalResponse(BaseModel):
    """The plan does not include what was asked for (``entitlements.plan_limit_http``)."""

    detail: EntitlementRefusalDetail


class PlainRefusalResponse(BaseModel):
    """A 402 that carries only a sentence (e.g. the batch plan gate)."""

    detail: str


class RequestValidationErrorResponse(BaseModel):
    """FastAPI's own 422 for a malformed request: a list of field errors."""

    detail: list[dict[str, Any]]


class IdempotencyKeyReusedDetail(BaseModel):
    code: Literal["idempotency_key_reused"]
    message: str


class IdempotencyKeyReusedResponse(BaseModel):
    """422 from POST /jobs or POST /batches: the idempotency key was already used
    by this account for a different request."""

    detail: IdempotencyKeyReusedDetail


# The 402 declaration shared by the routes that start runs.
RUN_START_402_RESPONSES: dict[int | str, dict[str, Any]] = {
    402: {
        "model": RunRefusalResponse | EntitlementRefusalResponse | PlainRefusalResponse,
        "description": (
            "Refused. A run refusal (frozen, ended, over the record limit) "
            "has a top-level `code`; a plan refusal has an object "
            "`detail`; anything else is a sentence in `detail`."
        ),
    },
}


class ScraperConfigResponse(BaseModel):
    id: str
    user_id: str
    name: str
    county: str
    state: str
    record_type: str
    fields: dict[str, Any] | list[str] | Any
    enrichment: dict[str, Any] | Any
    schedule: dict[str, Any] | Any
    deliver: dict[str, Any] | Any
    skip_trace_enabled: bool = False
    doc_types: list[str] | None = None  # Phase 2b: pre-foreclosure doc-type selection (None = legacy)
    # Phase 3: None = legacy/grandfathered (include TOD), False = exclude living-owner
    # TOD, True = opt-in. Frontend must NOT echo a default False for a None config (a
    # null read means grandfathered — only a real user toggle should write a value).
    include_living_owner_tod: bool | None = None
    # NULL for an ordinary standalone scrape; set when this config is one child of
    # a batch (one child per county x record_type). Exposed so the dashboard can
    # collapse a batch's children into the single top-level scrape the user
    # actually started, instead of rendering each child as its own scraper.
    # Mirrors JobResponse.batch_id, which already carries the same signal.
    batch_id: str | None = None
    active: bool
    created_at: datetime
    updated_at: datetime
    # Filled by GET /scrapers and GET /scrapers/{id}. Null on every other route
    # means "not computed", never "allowed".
    run_eligibility: ConfigRunEligibilityResponse | None = None
    # Filled by GET /scrapers/{id} for a pre-foreclosure scraper whose county offers a
    # document-type choice: the county's CURRENT {token: label} list and how it is
    # matched. Read from the registry, not the connectors list, so the Edit page can
    # repair a saved selection even while the county's connector is down or hidden.
    doc_type_options: dict[str, str] | None = None
    doc_type_confidence: str | None = None

    model_config = {"from_attributes": True}

    def model_post_init(self, __context: Any) -> None:
        # Backfill missing deliver keys so the frontend never has to
        # defensively access `deliver.formats?.map(...)`. Three Sprint
        # 4 verification configs were created with `deliver = {}` and
        # crashed the /scrapers and /deliver pages. This normalizer
        # runs on every response so any legacy config gets reasonable
        # defaults on read without a migration.
        if not isinstance(self.deliver, dict):
            self.deliver = {}
        else:
            # Shallow-copy so the redaction below never mutates the ORM-attached
            # JSON dict (defensive — GETs don't commit, but don't risk it).
            self.deliver = dict(self.deliver)
        self.deliver.setdefault("formats", ["csv"])
        self.deliver.setdefault("emails", [])
        self.deliver.setdefault("webhook_url", None)
        # The EFFECTIVE export layout, resolved exactly like the exporter does
        # (anything but crm_v1 exports legacy headers), so the UI never shows a
        # layout the file doesn't have.
        self.deliver["csv_layout"] = (
            "crm_v1" if self.deliver.get("csv_layout") == "crm_v1" else "legacy_v1"
        )
        # Security (Codex): HMAC secrets are WRITE-ONLY — never return them. A
        # stolen frontend token / XSS could otherwise read them and forge signed
        # webhook/dialer payloads. Expose only presence flags so the UI can show
        # "secret set" without leaking the value.
        self.deliver["webhook_secret_set"] = bool(self.deliver.get("webhook_secret"))
        self.deliver["dialer_webhook_secret_set"] = bool(self.deliver.get("dialer_webhook_secret"))
        # Thread 3: the PhoneBurner OAuth token is a credential — write-only too.
        self.deliver["phoneburner_access_token_set"] = bool(self.deliver.get("phoneburner_access_token"))
        # Destination URLs are credentials too (unsigned hooks): masked readback,
        # set flags above included, via the same helper the account export uses.
        self.deliver = redact_deliver(self.deliver)
        # Also normalize fields / enrichment / schedule defensively
        if isinstance(self.fields, list):
            self.fields = dict.fromkeys(self.fields, True)
        elif not isinstance(self.fields, dict):
            self.fields = {}
        if not isinstance(self.enrichment, dict):
            self.enrichment = {}
        if not isinstance(self.schedule, dict):
            self.schedule = {}


# Write-only deliver secrets — never returned in GET (redacted to *_set flags in
# ScraperConfigResponse). The edit path keeps a stored secret when the client
# leaves it blank, so these are the only fields a PATCH treats as "preserve on
# omit" instead of "replace".
DELIVER_SECRET_FIELDS: tuple[str, ...] = (
    "webhook_secret",
    "dialer_webhook_secret",
    "phoneburner_access_token",
)


class DeliverUpdate(BaseModel):
    """Deliver payload for PATCH /scrapers/{id} (edit). SHAPE-ONLY: every field is
    lenient here because the route re-validates the merged result by constructing a
    full DeliverConfig (single source of delivery validation). Two reasons this is
    a dedicated model and not DeliverConfig:

    1. Secret preservation — webhook_secret / dialer_webhook_secret /
       phoneburner_access_token are write-only (GET redacts them to *_set bool
       flags). On edit, omitted / null / blank means "keep the stored secret", a
       non-blank value means "replace". DeliverConfig's min-length + cross-field
       (require_connector_credentials) validators would wrongly reject a blank
       "keep" token, so they must NOT run until the route has injected the stored
       secrets back in.
    2. The frontend pre-fills the edit form from GET, whose deliver dict carries
       the write-only readback flags (webhook_secret_set, …). Those are declared
       below (and excluded from model_dump so they never reach DeliverConfig) so
       echoing them back is accepted — while extra="forbid" still rejects any OTHER
       unknown key. That matters because this is a REPLACE-whole payload: a silent
       typo like "webhook_ur" would otherwise drop the real webhook_url + its secret
       (Codex). A misspelled field 422s instead.
    """

    model_config = {"extra": "forbid"}

    emails: list[str] = Field(default_factory=list, max_length=10)
    formats: list[str] = Field(default=["csv"], max_length=5)
    webhook_url: str | None = None
    webhook_secret: str | None = None
    dialer_webhook_url: str | None = None
    dialer_webhook_secret: str | None = None
    dialer_type: str | None = None
    phoneburner_access_token: str | None = None
    phoneburner_owner_id: str | None = None
    # Declared because GET now returns the effective layout and a verbatim form echo
    # would otherwise 422 under extra="forbid" (breaking EVERY scraper edit). None =
    # keep stored (_merge_deliver); the merged DeliverConfig validates the value.
    csv_layout: str | None = None

    # Write-only readback flags emitted by GET. Accepted (so a verbatim form echo
    # doesn't 422) but excluded from model_dump — they are not real deliver fields
    # and must never reach DeliverConfig.
    webhook_secret_set: bool | None = Field(default=None, exclude=True)
    dialer_webhook_secret_set: bool | None = Field(default=None, exclude=True)
    phoneburner_access_token_set: bool | None = Field(default=None, exclude=True)


class CsvLayoutUpdate(BaseModel):
    """PUT /scrapers/{id}/csv-layout — switch ONE config's CSV export layout.

    A dedicated single-field write rather than a PATCH echo of GET's deliver dict:
    stored legacy deliver dicts can hold keys DeliverUpdate (extra="forbid") rejects
    (e.g. a singular "format"), so echoing them would 422 old scrapers. This touches
    only deliver.csv_layout and leaves every other stored key byte-identical.
    """

    model_config = {"extra": "forbid"}

    csv_layout: Literal["legacy_v1", "crm_v1"]


class ScraperConfigUpdate(BaseModel):
    """PATCH /scrapers/{id} — partial edit of an existing scraper config.

    SEMANTICS: every editable top-level field is optional. A field that is OMITTED
    keeps the stored value; a field that is PRESENT fully REPLACES it (sub-objects
    are replace-whole, NOT deep-merged — the edit wizard pre-fills the complete
    object). The one exception is deliver secrets (see DeliverUpdate): blank = keep.

    Identity (county / state / record_type) is immutable — it ties the config to a
    county_connector and to property_key/dedup/billing history. The fields are
    declared here ONLY so an attempt to change them is rejected with a clear 422
    (Codex P2: reject, don't silently ignore). extra="forbid" rejects any other
    unknown key.

    updated_at is REQUIRED: it is the optimistic-concurrency token (Codex P1). The
    client echoes the value it read from GET; the route 409s if the stored row has
    advanced since, preventing one edit session from silently clobbering another.
    """

    model_config = {"extra": "forbid"}

    updated_at: datetime

    name: str | None = Field(default=None, max_length=120)
    fields: FieldsConfig | None = None
    enrichment: EnrichmentConfig | None = None
    schedule: ScheduleConfig | None = None
    deliver: DeliverUpdate | None = None
    skip_trace_enabled: bool | None = None
    doc_types: list[str] | None = Field(default=None, max_length=10)
    # Phase 3: OMITTED keeps the stored value (an old None config stays grandfathered —
    # editing it must NOT silently flip TOD off); PRESENT replaces it. Only valid for a
    # probate config (route 422s otherwise).
    include_living_owner_tod: bool | None = None

    # Identity — accepted only so the route can 422 if a client tries to change it.
    county: str | None = None
    state: str | None = None
    record_type: str | None = None


# ─── Batch scrape (Piece 2) ─────────────────────────────────────────────────

class BatchCreateRequest(BaseModel):
    """Create a batch scrape: multiple counties x record types under one parent,
    sharing fields/enrichment/deliver. Fans out into N child scrapes. The batch
    owns delivery (one combined CSV); per-child delivery is suppressed.

    2B: `schedule` (same validated shape as single scrapers) makes the batch
    recur — the scheduler beat creates a new run when the schedule fires.
    Default (frequency='manual') = 2A behavior: one immediate run, no recurrence.
    Children always store schedule={} — the PARENT owns scheduling, and
    dispatch_scheduled_jobs skips frequency='manual' children."""

    name: str | None = Field(default=None, max_length=120)
    state: str = Field(max_length=16)
    counties: list[str] = Field(min_length=1, max_length=250)
    record_types: list[str] = Field(min_length=1, max_length=10)
    fields: FieldsConfig = FieldsConfig()
    enrichment: EnrichmentConfig = EnrichmentConfig()
    deliver: DeliverConfig = DeliverConfig()
    schedule: ScheduleConfig = ScheduleConfig()
    skip_trace_enabled: bool = False
    # Phase 3: applies ONLY to probate children of this batch (None/omitted => the
    # new probate default, exclude living-owner TOD; True => opt-in). Ignored for
    # non-probate record types in the batch — no 422, since a batch legitimately
    # spans multiple types.
    include_living_owner_tod: bool | None = None
    # What the combined export contains. Default overlaps_only: the product
    # point of a batch is leads on 2+ lists — singletons are obtainable from
    # single scrapes. Existing batches (created before this field) stay
    # 'everything' via the DB default; the route persists this value explicitly.
    delivery_mode: Literal["overlaps_only", "everything"] = "overlaps_only"
    # Optional idempotency key (migration 187), as JobCreate's: one per intended
    # batch (a UUID), reused when retrying a create whose response was lost.
    idempotency_key: str | None = Field(
        default=None, min_length=8, max_length=64, pattern=r"^[A-Za-z0-9_-]+$"
    )

    @field_validator("state")
    @classmethod
    def state_uppercase(cls, v: str) -> str:
        v = v.strip().upper()
        if len(v) != 2:
            raise ValueError("state must be a 2-letter code")
        return v

    @field_validator("counties", "record_types")
    @classmethod
    def dedupe_slugs(cls, v: list[str]) -> list[str]:
        cleaned = sorted({s.strip().lower() for s in v if s and s.strip()})
        if not cleaned:
            raise ValueError("at least one value required")
        return cleaned


class BatchCreateResponse(BaseModel):
    batch_id: str
    child_count: int  # number of (county x record_type) scrapes launched
    status: BatchRunStatus  # "pending" — the run + child jobs are created async by the worker


class BatchDeliveryCounts(BaseModel):
    """Honest delivery accounting (uncapped dataset facts, mode-interpreted)."""

    leads_total: int = 0
    overlaps_delivered: int = 0
    singletons_suppressed: int = 0
    unmatchable_no_parcel: int = 0


class BatchRunResponse(BaseModel):
    id: str
    batch_id: str
    status: BatchRunStatus  # pending | running | done | partial | failed | cancelled
    child_job_ids: list[str] = []
    excluded_no_date_count: int = 0
    failed_children: list[dict[str, Any]] | None = None
    combined_export_ready: bool = False  # status-derived — never expose the R2 key
    delivery_counts: BatchDeliveryCounts | None = None
    created_at: datetime
    completed_at: datetime | None = None

    model_config = {"from_attributes": True}


class BatchChildSummary(BaseModel):
    """One child scrape within a batch (county x record_type) and its job status."""

    config_id: str
    county: str
    record_type: str
    job_id: str | None = None  # None until the dispatch worker creates the job
    status: JobStatus = JobStatus.PENDING  # a child IS a job, so it uses the job state machine
    record_count: int = 0
    # Leads this child found that an EARLIER run already delivered (same per-row
    # rules as record_count: actionable, inside the tax cap). The "275 already
    # delivered" beside "15 new"; never summed into the batch's new figure.
    already_delivered_count: int = 0
    skip_trace_enabled: bool = False  # what this child was configured to do
    # The job's LATEST attempt: a retry re-stamps started_at (it is the attempt
    # token). finished_at is set on every terminal state (done, failed, the
    # batch barrier's cancel, a user cancel), so null means still in flight.
    started_at: datetime | None = None
    finished_at: datetime | None = None


class BatchAttention(BaseModel):
    """One reason a batch needs a look, in facts not a score. The UI words it.

    Codes: scrapes_failed (have = failed OR cancelled children, worded "did not
    finish"; of = child scrapes);
    low_parcel_coverage / low_mailing_coverage (one DONE scrape whose NEW leads
    carry the field on fewer than half, of >= 10; launch heuristics, not a county
    baseline); lookup_while_off (skip tracing configured off, yet a lookup was
    bought for a row of a child configured off, whatever the batch rollup)."""

    code: Literal["scrapes_failed", "low_parcel_coverage", "low_mailing_coverage", "lookup_while_off"]
    county: str | None = None
    record_type: str | None = None
    have: int | None = None
    of: int | None = None


class BatchSummaryResponse(BaseModel):
    """A batch + its (single, on-demand 2A) run status — for the list view."""

    id: str
    name: str | None = None
    state: str
    run_status: BatchRunStatus = BatchRunStatus.PENDING
    child_count: int = 0
    # Distinct record types across the batch's child scrapes (sorted). Lets the
    # Results page label a collapsed batch row ("Probate + Pre-foreclosure")
    # without reconstructing it from child jobs — which it can't, since those are
    # excluded from GET /jobs to keep the newest-100 window for standalone exports.
    record_types: list[str] = Field(default_factory=list)
    # Distinct counties across the batch's child scrapes (sorted). Mirrors
    # record_types so a collapsed batch row can say "King" / "Pierce, Snohomish"
    # without a second round-trip per batch.
    counties: list[str] = Field(default_factory=list)
    combined_export_ready: bool = False  # status-derived — never expose the R2 key
    delivery_mode: str = "everything"
    # Rows in the combined export as-delivered (mode-aware: overlaps_delivered for
    # overlaps_only, else leads_total). NULL until the run finalizes + writes
    # delivery_counts — so the Results page renders a batch as ONE row with the
    # deduped combined count, never the sum of child record_counts (overlaps are
    # collapsed, so a naive sum over-counts).
    combined_record_count: int | None = None
    created_at: datetime
    completed_at: datetime | None = None
    # One batch = one run row on the dashboard. These let that row say "1 of 2
    # complete" and "16 new" without loading every child (latest run only).
    children_done: int = 0
    children_failed: int = 0  # failed or cancelled: delivered nothing
    # Sum of the DONE children's record_count: the new records each scrape was
    # billed for, the same "15 new" / "1 new" each child shows. It counts records,
    # not properties: one property new on two lists counts twice here, and once in
    # the combined view (GET /leads quality.new_leads).
    new_records: int = 0
    # Skip tracing as CONFIGURED across the children: off, on, or mixed.
    skip_trace: Literal["off", "on", "mixed"] = "off"
    # Rows of the latest run's children answered by a lookup bought for them
    # (results.skip_trace_source = 'lookup'). Execution, not configuration: a batch
    # set "off" that shows a non-zero here is an anomaly, never hidden.
    contacts_looked_up: int = 0
    # Empty = nothing to flag. Each entry names the scrape and the numbers.
    attention: list[BatchAttention] = Field(default_factory=list)


class BatchDetailResponse(BatchSummaryResponse):
    """A batch with its per-child summary + failed-child detail — for the run view."""

    failed_children: list[dict[str, Any]] | None = None
    children: list[BatchChildSummary] = Field(default_factory=list)
    delivery_counts: BatchDeliveryCounts | None = None


class PhoneContact(BaseModel):
    """One skip-traced phone. ``type`` is Mobile|Landline|VoIP|null."""
    number: str
    type: str | None = None


class BatchLeadRow(BaseModel):
    """One combined-view lead — mirrors the combined CSV's columns."""

    id: str
    date_recorded: str | None = None
    party_name: str | None = None
    parcel_id: str | None = None
    property_address: str | None = None
    mailing_address: str | None = None
    phone: str | None = None
    phone_type: str | None = None
    email: str | None = None
    matched_record_types: list[str] = Field(default_factory=list)
    overlap_count: int = 1
    source_counties: list[str] = Field(default_factory=list)
    lead_subtype: str | None = None
    # Same meaning as ResultRow.date_is_auction_date: show date_recorded as blank.
    date_is_auction_date: bool = False
    # King tax only: the owner cell is blank because the name is still being looked
    # up (King's bulk extract redacts it), not because there is no owner. Derived per
    # page, never stored, never exported (src/utils/owner_pending.py).
    owner_name_pending: bool = False
    # No row of this property is new, and an EARLIER run delivered it to the
    # account (the Results page's already-delivered rule, results_category). A combined set spans all child rows, so without
    # this an already-delivered property reads as a fresh lead.
    already_delivered: bool = False
    # Multi-contact (up to 3 each), decoded like ResultRow.phones / .emails. The
    # scalar phone / email stay the primary values.
    phones: list[PhoneContact] | None = Field(
        default=None,
        description=(
            "Up to 3 skip-traced phones of the row this lead shows. null when the row "
            "has no list (never looked up, purged, or unreadable); [] when a lookup "
            "found none."
        ),
    )
    emails: list[str] | None = Field(
        default=None,
        description="Up to 3 skip-traced emails of the row this lead shows; same null / [] rules as phones.",
    )
    # Contact provenance of the row this lead shows, same vocabulary as ResultRow:
    # not_attempted|queued|submitted|hit|miss|errored|purged.
    skip_trace_status: str = Field(
        default="not_attempted",
        description=(
            "Skip-trace status of the row whose contact values are shown (the property's "
            "representative row), the same row-level meaning as ResultRow.skip_trace_status. "
            "The representative is chosen by the scalar phone / email only, so a sibling "
            "row with arrays but no scalar never displaces it. A decode failure never "
            "changes this value."
        ),
    )
    skip_trace_attempted_at: datetime | None = None  # when the answer was obtained
    # True when the contact is the account's OWN earlier answer copied onto this
    # row with no new lookup bought (results.skip_trace_source = 'reused'). This is
    # how a batch with skip tracing off can still show a contact: the UI must say so.
    contact_reused: bool = False
    contact_decode_failed: bool = Field(
        default=False,
        description=(
            "True when a stored contact value of this row could not be read and was "
            "dropped (phone, email, phone_type, phones incl. a phone's type, or emails). "
            "Show the contact as unavailable, never as a lookup result."
        ),
    )
    # Results parity (2026-10-11): the fields a single-scrape ResultRow carries, so a
    # batch lead is never less informative than the same lead in a regular run. Same
    # names, types and derivations as ResultRow.
    heirs: str | None = None
    legal_description: str | None = None
    doc_type: str | None = None
    enrichment_data: dict[str, Any] | None = Field(
        default=None,
        description=(
            "The representative row's enrichment_data with each record-type group's keys "
            "(tax, code violation, NTS auction) replaced by that group's source row's own."
        ),
    )

    @field_validator("enrichment_data", mode="before")
    @classmethod
    def _strip_internal_enrichment(cls, v: Any) -> Any:
        return _public_enrichment(v)

    # King tax only (king_tax_state.shown_fields): what the balance is worth today. A
    # balance is owed now only when tax_balance_status is "Current".
    tax_balance_as_of: date | None = None
    tax_balance_status: str | None = None
    tax_payment_status: str | None = None
    tax_state: str | None = None
    tax_sale_date: date | None = None
    # King only (src/utils/owner_basis.py): the taxpayer on the county account, or a name in
    # the recorded filing. Never the legal owner of record, which no source gives.
    owner_name_basis: str | None = None
    delinquent_amount: float | None = None
    delinquent_bill_year: int | None = None
    auction_date: date | None = None
    default_amount: float | None = None
    months_delinquent: int | None = None
    days_to_auction: int | None = None
    located_parcel_id: str | None = None
    located_parcel_match: str | None = None
    # Where each record-type group came from: a stacked property's groups are read
    # whole from one row of their own record type, which is usually NOT the row that
    # supplies the owner and contact (batch_export._GROUP_SOURCE_CTES). null = the
    # batch has no row of that type with data for this property.
    tax_source_id: str | None = None
    auction_source_id: str | None = None
    auction_source_record_type: str | None = None
    violation_source_id: str | None = None


class BatchQuality(BaseModel):
    """Data-quality facts over the whole combined set (one statement, see
    batch_export._QUALITY_SQL). Plain counts, never a blended score: each check is
    "N of M" so the UI can state it as-is. Exclusive groups:
    new_leads + already_delivered + not_new_not_delivered = leads;
    stacked + single_list + no_identity = leads.

    The with_* fields measure the row each combined lead SHOWS (what the CSV and the
    table deliver), not the best sibling row. Applicability (auction_applicable,
    tax_applicable) is per property. So a stacked lead whose probate row represents
    it counts as auction-applicable but missing its auction date: that is what the
    user receives, and the check must not report a pass the file does not contain.

    Known limit: with_phone / with_email count STORED values. A stored contact that
    cannot be decrypted is shown blank (UX 3.8s2 decoder) but still counted here.
    Production runs PII_ENCRYPTION_STRICT and had 0 such rows on 2026-10-04.
    """

    leads: int = 0
    new_leads: int = 0
    already_delivered: int = 0  # an EARLIER run delivered it (duplicate_reason prior_run)
    # Neither: only same-run siblings / superseded rows. Never handed over, never new.
    not_new_not_delivered: int = 0
    stacked: int = 0          # same property on 2+ record types in this batch
    stacked_new: int = 0      # of those, with at least one row new to the account
    single_list: int = 0
    no_identity: int = 0      # no parcel/address identity, so never cross-matched
    with_parcel: int = 0
    with_property_address: int = 0
    with_mailing_address: int = 0
    with_phone: int = 0
    with_email: int = 0
    contacts_looked_up: int = 0  # answered by a lookup bought for this row
    contacts_reused: int = 0     # the account's own earlier answer, no new lookup
    auction_applicable: int = 0  # pre-foreclosure / trustee-sale leads
    with_auction_date: int = 0
    with_default_amount: int = 0
    tax_applicable: int = 0      # tax-delinquent leads
    with_tax_balance: int = 0
    with_tax_year: int = 0


class BatchLeadsPage(BaseModel):
    """A page of the combined batch view + live honest counts."""

    leads: list[BatchLeadRow]
    counts: BatchDeliveryCounts
    delivery_mode: str
    page: int
    page_size: int
    # Rows in the CURRENT mode (overlaps_only => overlaps_delivered), NARROWED by
    # the active filters — this is what pagination pages over, so it must track
    # the filter or the pager would offer pages that render empty.
    total: int
    # Echo of the applied filters (null = not filtering on that axis).
    record_type: str | None = None
    county: str | None = None
    # Facet values actually present in the mode-filtered combined set. Computed
    # WITHOUT the active filters so the option list doesn't collapse to the single
    # value the user just picked, and so the UI can hide the County control
    # entirely for a single-county batch.
    available_record_types: list[str] = Field(default_factory=list)
    available_counties: list[str] = Field(default_factory=list)
    # Echo of the new-vs-delivered filter (null = both).
    delivery: Literal["new", "delivered"] | None = None
    quality: BatchQuality = Field(default_factory=BatchQuality)


# ─── Jobs ─────────────────────────────────────────────────────────────────────

class JobCreate(BaseModel):
    scraper_config_id: str = Field(max_length=64)  # UUID string
    trigger: str = Field(default="manual", max_length=16)  # manual | test
    # Optional idempotency key (migration 181). Send one per intended run (a UUID)
    # and reuse it when retrying a create whose response was lost: the original
    # job comes back instead of a second run. A body field, not a header: the
    # dashboard's same-origin proxy forwards only content-type and accept.
    idempotency_key: str | None = Field(
        default=None, min_length=8, max_length=64, pattern=r"^[A-Za-z0-9_-]+$"
    )

    @field_validator("trigger")
    @classmethod
    def valid_trigger(cls, v: str) -> str:
        if v not in {"manual", "test"}:
            raise ValueError("trigger must be manual or test")
        return v


# What each stage is called in front of a customer. The key set is JOB_STAGES
# (src/config/constants.py); a stage with no entry here falls through to the
# status wording rather than leaking an identifier onto the screen.
#
# The copy describes the ACTIVITY, not the implementation: nobody outside this
# codebase needs to know about Playwright contexts, dedup hashes or R2. It also
# never claims more than the worker is doing — "Queuing contact lookups" rather
# than "Finding contact information", because the provider answers long after
# this job is finished and a run that promised the latter would be lying about
# work it never waited for.
_STAGE_LABELS: dict[str, str] = {
    "preparing": "Getting this run ready",
    "connecting": "Connecting to the county records system",
    "searching": "Searching county records",
    "scraping": "Collecting records",
    "saving": "Saving records",
    "deduping": "Checking for leads you already have",
    "exporting": "Preparing your file",
    "enriching": "Adding property and mailing details",
    "address_lookup": "Looking up property and mailing addresses",
    "address_lookup_gis": "Checking county parcel records",
    "queuing_contacts": "Queuing contact lookups",
    "finalizing": "Finishing up",
}

# Fallback wording for a job whose row carries no stage: claimed by a worker from
# before migration 099, or terminalized before it reported one. Coarser on
# purpose. `status` cannot be more specific than this — that is why `stage` exists.
_STATUS_LABELS: dict[str, str] = {
    "pending": "Waiting to start",
    "queued": "Waiting to start",
    "probing": "Connecting to the county records system",
    "scraping": "Collecting records",
    "enriching": "Adding property and mailing details",
}

# Singular nouns for `progress_unit`, so a connector that works in 90-day windows
# is never described as being on "page 2". NULL unit = the shape of the work was
# not reported, so the count is shown without a noun rather than with a guessed one.
_UNIT_NOUNS: dict[str, str] = {
    "page": "Page",
    "chunk": "Part",
    "parcel": "Property",
    "record": "Record",
}


def _stage_label(
    *,
    stage: str | None,
    status: str,
    units_done: int | None,
    units_total: int | None,
    progress_unit: str | None,
    records_found: int | None,
) -> str | None:
    """One line saying what this run is doing, with counts only where measured.

    Counts are appended ONLY from observations that exist. A missing total yields
    "Part 3", not "Part 3 of 0" and not "Part 3 of ?" — there is no denominator, so
    none is implied. A missing count yields the activity alone, which is the honest
    thing to show while a connector is working and has not reported yet.
    """
    # `status` arrives as a JobStatus, which is a `str, Enum`: str() on it yields
    # "JobStatus.PENDING", not "pending". Going through .value keeps the lookup
    # working whether the caller passes the enum or a plain string.
    status_key = getattr(status, "value", status)
    label = _STAGE_LABELS.get(stage or "") or _STATUS_LABELS.get(str(status_key))
    if label is None:
        return None

    noun = _UNIT_NOUNS.get(progress_unit or "")
    if units_done is not None and units_total is not None and units_total > 0:
        # 0 of N is shown, not suppressed. A connector that learns its denominator
        # before it has collected anything (King announces its chunk count up
        # front) can then say how big the job is straight away, which is the most
        # reassuring thing available during the long silent opening.
        count = (
            f"{noun} {units_done:,} of {units_total:,}" if noun
            else f"{units_done:,} of {units_total:,}"
        )
        return f"{label}: {count}"
    if units_done is not None and units_done > 0:
        # A count with no denominator. "Page 3", never "Page 3 of 0".
        return f"{label}: {noun} {units_done:,}" if noun else f"{label}: {units_done:,}"

    # No unit count, but a record total was observed. 0 is worth saying out loud on
    # a stage past the scrape: it means the county answered and had nothing, which
    # is a result, not a missing reading.
    if records_found is not None and stage not in (None, "preparing", "connecting", "searching"):
        return f"{label}: {records_found:,} records found"
    return label


# Stages during which the record count is still GROWING, and so the only ones where
# extrapolating a total from it means anything. None is included for a row written by
# a worker predating migration 099: it reports no stage at all, and its page counters
# are scrape pages, so the extrapolation is the same one it has always made.
_RECORD_PRODUCING_STAGES: frozenset[str | None] = frozenset({None, "searching", "scraping"})


class RunBreakdown(BaseModel):
    """What happened to every record a finished run found (src/api/run_breakdown.py).

    records_found = dropped_before_save + no_address + same_run_merged
                  + already_delivered + not_qualified + over_quota + new

    Mutually exclusive, first match wins per saved row: no usable address, then
    combined into another row of this run, then already delivered by an earlier run
    of this account, then held back as not qualified (a code violation without a
    confirmed owner, parcel or mailing address; never billed), then past the plan cap; `new` is what was delivered and billed
    (equal to record_count on a snapshot). RAW: no tax cap and no view filter, so on
    a tax run `already_delivered` can exceed the tab's `already_delivered_count`.
    """

    # Records found but never saved (the living-TOD filter and the save-time merge),
    # PLUS rows withheld by a privacy rule (migration 126): those are saved, but the
    # customer view folds them in on purpose (run_breakdown.customer_view), so this is
    # the customer-facing "filtered out before processing" aggregate and no number
    # reveals that a person in the run opted out. The frozen columns keep the split.
    # None = unknown: a live reading of a run that never recorded records_found, or
    # one that was retried (its saved rows span attempts).
    dropped_before_save: int | None = None
    no_address: int
    same_run_merged: int
    already_delivered: int
    # 0 on every run that has no lead-qualification policy (all but code violations).
    not_qualified: int = 0
    over_quota: int
    new: int


# "snapshot": frozen by the worker when the run finished, in the same transaction
# as the bill. "live": the same partition read now, for a finished run with no
# snapshot; post-completion backfills move it.
BreakdownBasis = Literal["snapshot", "live"]


class JobCompletedCount(BaseModel):
    """How many of the caller's runs finished successfully in [start, end)."""

    count: int


class JobCompletedCountRefused(BaseModel):
    """The window was missing, unparseable, without an offset, empty, inverted or
    longer than 26 hours. A fixed sentence; the rejected input is never echoed."""

    detail: str


class JobResponse(BaseModel):
    id: str
    user_id: str
    scraper_config_id: str
    status: JobStatus
    trigger: str
    page_current: int
    page_total: int
    record_count: int
    export_key: str | None
    error_message: str | None
    retry_count: int
    date_from: str | None = None       # resolved scrape date range
    date_to: str | None = None
    started_at: datetime | None
    finished_at: datetime | None
    created_at: datetime
    # Last liveness ping from the worker that owns this attempt (written every
    # ~60s by run_scrape_job's HeartbeatThread). Exposed so the client can stop
    # claiming a run is live when nothing has reported in. NULL means UNOBSERVED
    # (claimed by an older worker image, or claimed seconds ago), never "dead".
    last_heartbeat_at: datetime | None = None
    # Scraper config context — avoids separate lookup on frontend
    scraper_name: str | None = None
    county: str | None = None
    state: str | None = None
    record_type: str | None = None
    # Set when this job is a child of a batch scrape (its config carries batch_id).
    # The Results page uses this to HIDE batch children from the per-job export list
    # (a batch delivers ONE combined row, not one row per child — child delivery is
    # suppressed at create time). NULL for a standalone scrape.
    batch_id: str | None = None

    # ── Progress OBSERVATIONS (migration 099, straight passthrough) ───────────
    # NULL means UNOBSERVED and must NEVER be rendered as 0. That distinction is
    # the entire point: `page_current`/`page_total`/`record_count` above are NOT
    # NULL DEFAULT 0, so a run that has measured nothing yet is indistinguishable
    # from one that measured and found nothing — which is how the Live Run page
    # came to show a giant 0% for 401 consecutive seconds of a healthy run.
    #
    # Each is independently unknown, because the scrapers learn them at different
    # moments: after a page loop reports (page_num, 0, n) the completed count is
    # known and the total is not, while King announces its chunk total before it
    # has found a single record.
    stage: str | None = None
    stage_started_at: datetime | None = None
    records_found: int | None = None   # raw scrape total; 0 here is a REAL zero
    units_done: int | None = None
    units_total: int | None = None     # NULL = no denominator, so no percentage
    progress_unit: str | None = None   # page | chunk | parcel | record
    last_progress_at: datetime | None = None
    # NOT BEFORE, never a promise (see the column comment): the watchdog's
    # stranded-retry branch keys on created_at, so an old job can be re-delivered
    # ahead of this. Any countdown built on it must be worded as an earliest time.
    next_retry_at: datetime | None = None

    # ── Computed (not stored) ─────────────────────────────────────────────────
    # How far through the CURRENT ACTIVITY, or NULL. Deliberately not a whole-run
    # figure: the only denominator any connector produces measures the scrape, and
    # on the run we traced the scrape was 401 of 522 seconds, so presenting its
    # 100% as "job complete" would be a fabricated number wearing a real one's
    # clothes (Codex P1). Clients must render it beside `stage_label`, never alone.
    progress_pct: int | None = None
    # How long the current activity has been running. Feeds "still connecting to
    # King County" reassurance, which may only be shown while progress_stalled is
    # false — otherwise it asserts a run is fine when nothing is reporting.
    stage_seconds: int | None = None
    # Human copy for `stage`. Lives here so one wording change can never leave the
    # API and the UI disagreeing about what the worker is doing. Display text only:
    # its counts are grouped for reading ("Part 4,089 of 10,000", `f"{n:,}"`, the
    # same en-US grouping the web app uses), so clients must not parse it; the numbers
    # are in units_done, units_total, records_found and record_count (progress_unit
    # names what units_done counts).
    stage_label: str | None = None
    estimated_total_records: int | None = None
    estimated_seconds_remaining: int | None = None
    estimated_time_remaining: str | None = None  # "2m 30s", "45s", "Done"
    elapsed_seconds: int | None = None
    elapsed_time: str | None = None  # "1m 15s"
    # The same display text as stage_label ("Collecting records: Part 3 of 5"); not
    # for parsing, see stage_label.
    progress_label: str | None = None
    # True when this job holds an ACTIVE status but nothing has reported progress
    # for HEARTBEAT_STALE_MINUTES. The client must use it to stop presenting the
    # run as live: a worker killed mid-scrape (deploy, OOM, hard timeout) leaves
    # the row in 'scraping' with no exception and no finished_at, and every label
    # below would otherwise keep describing work that stopped. It is a statement
    # about MISSING OBSERVATIONS, not proof the worker died — the watchdog re-queues
    # on the same threshold, so a stalled job is one the system is about to recover.
    progress_stalled: bool = False
    # Migration 106: the run-count breakdown frozen when the run finished. SNAPSHOT
    # ONLY here (no query per job): None for runs with no snapshot (older, retried,
    # or not finished); the results page reports a live one for those. No live
    # fallback on the list: the shell polls GET /jobs every 5 s, and the narrowest
    # live count measured p95 ~10 s for the largest account (UX 2d, 2026-09-30).
    breakdown: RunBreakdown | None = Field(
        default=None,
        description=(
            "What happened to every record this run found, frozen when it finished "
            "(snapshot only; null when the run has no valid snapshot: not finished, "
            "finished before snapshots existed, retried, or rejected on read). "
            "`already_delivered` is ACCOUNT-WIDE: a lead counts if any earlier run of "
            "this account, by any scraper or record type, delivered it. RAW: no tax "
            "cap and no view filter, so it can exceed the results tab's "
            "`already_delivered_count` on a tax run."
        ),
    )
    breakdown_basis: BreakdownBasis | None = Field(
        default=None,
        description="Always `snapshot` when `breakdown` is set here; null otherwise.",
    )
    # True while a bounded transient retry is waiting out its backoff. The row is
    # 'pending' with retry_count > 0, which otherwise reads as "queued, waiting for
    # capacity" and looks frozen for the whole 5- or 20-minute delay.
    retry_pending: bool = False

    model_config = {"from_attributes": True}

    @staticmethod
    def _fmt_time(secs: int | None) -> str | None:
        if secs is None:
            return None
        if secs <= 0:
            return "0s"
        mins, s = divmod(secs, 60)
        if mins > 0:
            return f"{mins}m {s}s"
        return f"{s}s"

    def model_post_init(self, __context: Any) -> None:
        now = datetime.now(UTC)

        # Elapsed time. For a finished job the clock STOPS at finished_at — measuring
        # to "now" kept growing forever (an 8-second job read "357m 9s" six hours
        # later, live 2026-09-02) and fed the per-page estimate below.
        if self.started_at:
            started = self.started_at if self.started_at.tzinfo else self.started_at.replace(tzinfo=UTC)
            end = now
            if self.finished_at and self.status in (JobStatus.DONE, JobStatus.FAILED, JobStatus.CANCELLED):
                end = self.finished_at if self.finished_at.tzinfo else self.finished_at.replace(tzinfo=UTC)
            self.elapsed_seconds = max(0, int((end - started).total_seconds()))
            self.elapsed_time = self._fmt_time(self.elapsed_seconds)

        # Terminal states. 100 on DONE is not an extrapolation — the run finished —
        # so it stays; everything else here is cleared because there is no activity
        # left to describe. `record_count` is the right number in this one place: at
        # DONE it holds the BILLED non-duplicate count, which is what the customer
        # receives. `records_found` (what the scrape turned up, duplicates included)
        # stays available beside it for anyone who needs the other number.
        if self.status in (JobStatus.DONE, JobStatus.FAILED, JobStatus.CANCELLED):
            self.progress_pct = 100 if self.status == JobStatus.DONE else None
            self.estimated_seconds_remaining = 0
            self.estimated_time_remaining = "Done" if self.status == JobStatus.DONE else None
            # "new leads", not "records": record_count is the billed new-lead count,
            # and calling it "records" beside records_found was one of the four
            # disagreeing numbers of UX F-001.
            self.progress_label = (
                f"Complete: {self.record_count:,} new "
                f"lead{'' if self.record_count == 1 else 's'}"
                if self.status == JobStatus.DONE
                else self.status.value.title()
            )
            self.stage_label = self.progress_label
            # A finished run has no current activity, so a stage clock would only
            # count time since it stopped.
            self.stage_seconds = None
            # Nor a next attempt. A job can be CANCELLED while it is sitting out a
            # transient-retry backoff, and the cancel path does not clear the column,
            # so the row keeps a `next_retry_at` that nothing will ever act on. Left
            # in the response it is a deadline for an attempt that cannot happen
            # (Codex round 7). Suppressed HERE rather than cleared in the cancel
            # UPDATE on purpose: this covers every terminal path, and every row
            # already in the table, without a backfill. The column itself is
            # untouched, so the watchdog and any forensics still see what was
            # scheduled.
            self.next_retry_at = None
            return

        # ── Liveness, before any "in progress" label is chosen ────────────────
        # A job whose worker was killed mid-run keeps an ACTIVE status, a NULL
        # finished_at and a NULL error_message: there is no exception to record
        # when a container is stopped. Nothing below can tell that apart from real
        # work, so decide it here, from the liveness signal, and let the labels
        # defer to it. Thresholds are shared with the watchdog (constants.py) so
        # the UI never calls a job stalled earlier or later than the code that
        # actually recovers it.
        if self.status in STUCK_CHECK_STATUSES:
            if self.last_heartbeat_at is not None:
                beat = (
                    self.last_heartbeat_at
                    if self.last_heartbeat_at.tzinfo
                    else self.last_heartbeat_at.replace(tzinfo=UTC)
                )
                self.progress_stalled = beat < now - timedelta(
                    minutes=HEARTBEAT_STALE_MINUTES
                )
            elif self.started_at is not None:
                # No heartbeat ever observed for this attempt. NULL is "unobserved",
                # not "dead", so fall back to the same conservative age cutoff the
                # watchdog uses for these rows rather than guessing early.
                started = (
                    self.started_at if self.started_at.tzinfo
                    else self.started_at.replace(tzinfo=UTC)
                )
                self.progress_stalled = started < now - timedelta(
                    minutes=STUCK_STARTED_AT_FALLBACK_MINUTES
                )
            else:
                # ZOMBIE: an active status with NEITHER a heartbeat NOR a started_at.
                # The worker died between the broker delivery and the claim, so the
                # row never recorded an attempt at all. Age since creation is the
                # only evidence there is, and the watchdog already re-queues these on
                # exactly this cutoff — without this branch the API would report a
                # zombie as live indefinitely while the watchdog was recovering it
                # (Codex).
                created = (
                    self.created_at if self.created_at.tzinfo
                    else self.created_at.replace(tzinfo=UTC)
                )
                self.progress_stalled = created < now - timedelta(
                    minutes=ZOMBIE_UNSTARTED_MINUTES
                )

        # A bounded transient retry waiting out its backoff. Checked before the
        # generic PENDING label so a retrying job does not read "Waiting to start".
        if self.status == JobStatus.PENDING and self.retry_count > 0:
            self.retry_pending = True
            self.progress_label = "Waiting to retry"
            self.stage_label = self.progress_label
            return

        if self.progress_stalled:
            # No exception class, no task id, no URL. Deliberately does NOT promise
            # a restart: the watchdog re-queues a stalled job only while its retry
            # budget lasts, and permanently fails it once that is spent, so
            # "will restart automatically" would be a promise broken for exactly
            # the jobs that most need honest wording (Codex). "Checking on this
            # run" is true in both cases.
            self.progress_label = "No recent progress reported. Checking on this run."
            self.stage_label = self.progress_label
            # Deliberately leaves stage/stage_seconds alone: the row still records
            # which activity the run was in when it went quiet, and "stuck while
            # connecting" is the most useful thing support can be told. What must
            # NOT happen is the client pairing that stage with reassuring copy —
            # progress_stalled is the field that settles which of the two it is.
            return

        # ── How far through the CURRENT ACTIVITY ──────────────────────────────
        # Both operands must be REAL observations. units_total is NULL for most
        # connectors — they never learn a denominator — and NULL is exactly why no
        # percentage may be shown for them. Nothing here may fall back to elapsed
        # time, to a fixed per-stage weight, or to any other stand-in: a number the
        # user reads as measured progress must have been measured.
        #
        # The percentage can go DOWN, and that is correct. A chunked scraper can
        # discover more work mid-run, and revising 60% to 40% with the new counts
        # beside it is honest, where freezing or capping it is not (Codex). The only
        # clamp is min(99): a stage that is 99.6% through is not finished, and
        # rounding it to 100 would announce a completion that has not happened.
        # Legacy fallback, and it is NOT a compatibility shim to delete later: the
        # rolling deploy alone guarantees rows written by a worker that predates
        # migration 099, and every job already in flight when it lands is one. Without
        # this the live page would go blank for them instead of improving.
        #
        # The translation is exact rather than approximate. on_progress has always
        # passed page_total=0 to mean "no denominator", so a legacy 0 becomes NULL
        # (unknown) and never 0 (measured zero) — the ambiguity these columns exist to
        # remove is resolved the conservative way, toward "we do not know".
        # record_count backfills records_found only while the job is NOT terminal: at
        # `done` it has been overwritten with the billed count, and the terminal
        # branch above has already returned by the time this runs.
        # Gated on a NULL stage, which is precisely "this row was written by a worker
        # that predates migration 099". Without that gate the fallback fights the
        # fix above: a worker that HAS reported clears units_done/units_total when it
        # changes activity, and the legacy page counters — which the worker still
        # writes, and which still hold the finished scrape's 5/5 — would immediately
        # restore them onto enrichment (Codex).
        legacy_worker = self.stage is None
        if legacy_worker:
            if self.units_done is None and self.page_current > 0:
                self.units_done = self.page_current
            if self.units_total is None and self.page_total > 0:
                self.units_total = self.page_total
        # records_found is run-level, not per-activity, so it is safe to backfill for
        # any worker: at this point the job is non-terminal, so record_count has not
        # yet been overwritten with the billed count.
        if self.records_found is None and self.record_count > 0:
            self.records_found = self.record_count

        # How long the CURRENT activity has been running. Computed here, above
        # the extrapolations, because they divide by it: elapsed_seconds covers
        # the WHOLE RUN, and the run that motivated all of this spent 401 of its
        # 522 seconds connecting before the scrape reported a single unit. Feed
        # that prelude into a per-unit rate for the stage that came after it and
        # the ETA is inflated by minutes, which is the same lie as a fake
        # percentage wearing a different hat. The counters are already cleared
        # on every stage change, so both operands measure the same activity.
        if self.stage_started_at is not None:
            entered = (
                self.stage_started_at if self.stage_started_at.tzinfo
                else self.stage_started_at.replace(tzinfo=UTC)
            )
            self.stage_seconds = max(0, int((now - entered).total_seconds()))

        done, total = self.units_done, self.units_total
        # `done >= 0`, not `> 0`. A connector that learns its denominator before it
        # has finished anything — King announces its chunk count up front — has
        # MEASURED that none of six chunks are done. That is a known zero, and
        # _stage_label already publishes it as "Part 0 of 6"; refusing the matching
        # 0% left the same observation described as measured by one field and
        # unknown by another, and the client indeterminate while holding a real
        # denominator (Codex round 5). This is the mirror of the bug this whole
        # change exists to fix, and it is wrong for the same reason: unknown and
        # zero are different, in BOTH directions. A run with no denominator still
        # gets NULL and still renders indeterminate — that is the common case.
        if total is not None and total > 0 and done is not None and done >= 0:
            self.progress_pct = min(99, int(done / total * 100))

            # Extrapolations, both from the SAME per-unit rate. Gated on two or more
            # completed units: with one, the rate is that unit alone, and the first
            # unit of a scrape carries all of the browser startup and captcha cost,
            # so a one-unit estimate is routinely wrong by minutes.
            if done >= 2:
                # "How many records will this find in total?" is only answerable
                # while records are still being found AND the unit being counted is
                # one the record count grows with. Pierce reports its mid-scrape
                # parcel lookup as `on_progress(found, len(inst_map), None,
                # "parcel_lookup", unit="parcel")`: units are PARCELS while
                # records_found still holds the already-final scrape total, so
                # records_found / done * total multiplied a finished count by a
                # parcel ratio and published the product as an estimate — 100
                # records and 50 parcels giving 250 (Codex round 4). Unknown is the
                # right answer there; the real total is already on screen beside it.
                if (
                    self.records_found
                    and self.progress_unit != "parcel"
                    and self.stage in _RECORD_PRODUCING_STAGES
                ):
                    self.estimated_total_records = int(self.records_found / done * total)
                # stage_seconds is NULL only for a worker that predates
                # migration 099 and never reported a stage; for that row the
                # whole run IS the one unmeasured activity, so elapsed_seconds
                # is the honest denominator rather than a downgrade.
                rate_seconds = (
                    self.stage_seconds
                    if self.stage_seconds is not None
                    else self.elapsed_seconds
                )
                if rate_seconds and rate_seconds > 0:
                    secs_per_unit = rate_seconds / done
                    self.estimated_seconds_remaining = max(
                        0, int(secs_per_unit * (total - done))
                    )
                    self.estimated_time_remaining = self._fmt_time(
                        self.estimated_seconds_remaining
                    )

        # ── What the worker is doing, in the customer's words ─────────────────
        # `stage` is the specific answer and `status` is the fallback for a job
        # claimed by a worker too old to report one (NULL stage). Counts are
        # appended only when they were actually observed.
        self.stage_label = _stage_label(
            stage=self.stage,
            status=self.status,
            units_done=self.units_done,
            units_total=self.units_total,
            progress_unit=self.progress_unit,
            records_found=self.records_found,
        )
        self.progress_label = self.stage_label


# The qualification vocabulary (src/api/lead_qualification.py; a test pins them equal).
QualificationState = Literal["qualified", "enrichment_pending", "needs_review", "not_qualified"]
QualificationReason = Literal[
    "missing_owner", "owner_conflict", "parcel_unresolved", "address_ambiguous",
    "missing_property_address", "mailing_unresolved", "invalid_case_data", "unsupported_source",
    "owner_pending", "owner_not_on_record",
]
# Fields an already-delivered copy may show from the lead its earlier run delivered.
OriginalField = Literal["party_name", "parcel_id", "property_address", "mailing_address"]


class ResultRow(BaseModel):
    id: str
    date_recorded: str | None
    party_name: str | None
    heirs: str | None
    legal_description: str | None
    doc_type: str | None = None
    parcel_id: str | None
    property_address: str | None
    mailing_address: str | None
    enrichment_data: dict[str, Any] | None

    @field_validator("enrichment_data", mode="before")
    @classmethod
    def _strip_internal_enrichment(cls, v: Any) -> Any:
        return _public_enrichment(v, tax_judged=False)   # model_post_init reads the stored tax facts

    # Sprint 4: skip trace fields (populated asynchronously via the
    # dispatcher + Tracerfy webhook ingest path)
    phone: str | None = None
    phone_type: str | None = None
    phone_dnc_flag: bool | None = None
    email: str | None = None
    # Multi-contact: up to 3 each. phone/email above remain the primary
    # (= phones[0]/emails[0]); these surface the extras for display.
    phones: list[PhoneContact] | None = None
    emails: list[str] | None = None
    # not_attempted|queued|submitted|hit|miss|errored|purged
    # 'purged' is terminal: the Privacy Policy §7 retention sweep deleted this row's aged
    # contact data. It establishes neither the lookup outcome nor a charge: the sweep
    # can purge a former hit, miss, errored or unknown-status row (see
    # SkipTraceStatus.PURGED). Treat it as "no contact data".
    skip_trace_status: str = "not_attempted"
    skip_trace_attempted_at: datetime | None = None
    is_duplicate: bool = False
    # Provenance of an already-delivered row (NULL on new rows), stamped by the
    # worker when it classified the row: the earlier run of this account that held
    # the dedup claim, and when that run took it. CLAIM time, not proof of
    # delivery; the two flags below are what the page may claim beyond that.
    duplicate_reason: str | None = None
    duplicate_source_job_id: str | None = None
    duplicate_source_at: datetime | None = None
    # Set only in the already_delivered view, per page, never stored.
    # available: the source run still exists, belongs to this account and finished,
    #   so "View original run" can open it.
    # original_visible: that run still LISTS this property as one of its new leads
    #   (same account, same key, not a duplicate, actionable, in the tax cap), which
    #   is what makes "delivered by your run" a checkable statement rather than a
    #   claim-ledger inference.
    duplicate_source_available: bool | None = None
    duplicate_original_visible: bool | None = None
    # Phase 4: structured tax-delinquency fields (King tax_delinquent only; NULL
    # elsewhere). Surfaced so the results view can show + filter by them.
    delinquent_amount: float | None = None
    delinquent_bill_year: int | None = None
    # King tax only (king_tax_state.shown_fields): what the balance is worth today. A
    # balance is owed now only when tax_balance_status is "Current".
    tax_balance_as_of: date | None = None
    tax_balance_status: str | None = None
    tax_payment_status: str | None = None
    tax_state: str | None = None
    tax_sale_date: date | None = None
    # King only (src/utils/owner_basis.py): the taxpayer on the county account, or a name in
    # the recorded filing. Never the legal owner of record, which no source gives.
    owner_name_basis: str | None = None
    # Tier 0 (migration 057): owner-location flags, straight passthrough from the
    # stored columns (tri-state True/False/None=unknown).
    property_state: str | None = None
    owner_state: str | None = None
    absentee_owner: bool | None = None
    out_of_state_owner: bool | None = None
    # NTS Tier 1 (migration 059): matched trustee-sale auction data (pre_foreclosure).
    auction_date: date | None = None
    default_amount: float | None = None
    nts_match_confidence: float | None = None
    # True when date_recorded is the auction date a scraper stood in for a missing
    # notice date (trustee_sale, Snohomish pre_foreclosure). Not a notice date: show and
    # export it as blank. date_recorded itself is left as stored (it feeds dedup).
    date_is_auction_date: bool = False
    created_at: datetime
    # Derived signals (Tier 0, src/utils/lead_signals.py): computed at serialize
    # time, never stored. Populated in model_post_init from the fields above.
    # tax-only: months_delinquent / wa_foreclosure_eligible (None/False off-tax).
    months_delinquent: int | None = None
    wa_foreclosure_eligible: bool = False
    freshness_days: int | None = None
    contactability_score: int = 0
    days_to_auction: int | None = None
    # The county parcel this lead was located on by map point when the source gave no
    # parcel number (King/Seattle code violations): shown as the Parcel ID, but it is
    # NOT parcel_id, which stays the billing/dedup identity. Exact (street + ZIP),
    # street-only and County address-point matches are exposed; address-only candidates
    # and condo complexes never (src/utils/located_parcel.py). None whenever parcel_id is set.
    located_parcel_id: str | None = None
    # How the located parcel matched: "exact" (street + ZIP), "street_only" (the source
    # gave no ZIP) or "address_point" (King's own address point for this address names
    # this parcel, and the complaint's coordinates fall on it). None whenever
    # located_parcel_id is None.
    located_parcel_match: str | None = None
    # King tax only: the owner cell is blank because the name is still being looked
    # up (King's bulk extract redacts it), not because there is no owner. Derived per
    # page, never stored, never exported (src/utils/owner_pending.py).
    owner_name_pending: bool = False
    # Code violations only (rows stamped with the qualification policy), set on the
    # new and not_qualified lists, derived per page from the row as it is NOW, never
    # stored. A held row a sweep completed later reads "qualified": the hold is frozen
    # and a later run delivers it. On a held row the REASONS are the ones it was held
    # for (frozen with the hold, #547), so "qualified" with reasons means "complete now,
    # held for these". None on rows the policy does not cover.
    qualification_state: QualificationState | None = None
    qualification_reasons: list[QualificationReason] | None = None
    # Already-delivered list only: the fields this duplicate copy shows from the lead
    # its earlier run delivered, because the copy itself was never enriched. Filled
    # only where the copy is blank, never over a value it has. Response only, never
    # stored or exported. None when nothing was filled.
    filled_from_original: list[OriginalField] | None = None
    # A code violation the gate held at its run and src/workers/cv_late_delivery.py
    # delivered (and charged) later, once its owner and mailing address were found: when.
    # From the row's enrichment_data.late_delivery stamp. None for every other row.
    delivered_late_at: datetime | None = None

    model_config = {"from_attributes": True}

    @field_validator("phones", mode="before")
    @classmethod
    def _clean_phones(cls, v: Any) -> Any:
        # Tolerate legacy/malformed JSON so one bad contact can't 500 the whole
        # authorized results page. Keep only {number:str} entries, cap at 3.
        if not isinstance(v, list):
            return None
        out: list[dict] = []
        for item in v:
            if isinstance(item, dict):
                num = item.get("number")
                if isinstance(num, str) and num.strip():
                    typ = item.get("type")
                    out.append({"number": num.strip(), "type": typ if isinstance(typ, str) else None})
            if len(out) >= 3:
                break
        return out

    @field_validator("emails", mode="before")
    @classmethod
    def _clean_emails(cls, v: Any) -> Any:
        if not isinstance(v, list):
            return None
        return [e.strip() for e in v if isinstance(e, str) and e.strip()][:3]

    def model_post_init(self, __context: Any) -> None:
        # Sanitize HTML entities from all string fields before API response
        for field in ("property_address", "mailing_address", "party_name", "heirs", "legal_description"):
            val = getattr(self, field, None)
            if val and isinstance(val, str):
                cleaned = val.replace("&nbsp;", "").replace("&amp;", "&").strip()
                object.__setattr__(self, field, cleaned if cleaned else None)
        # Defensive cap: never expose more than 3 contacts even if a row somehow
        # stored more (the workers already cap at 3).
        if self.phones and len(self.phones) > 3:
            object.__setattr__(self, "phones", self.phones[:3])
        if self.emails and len(self.emails) > 3:
            object.__setattr__(self, "emails", self.emails[:3])
        # Derived signals: computed point-in-time from this row's own fields.
        # date_recorded_parsed isn't a ResultRow field, so freshness falls back to
        # parsing the date_recorded string (handled inside derive_signals).
        from datetime import UTC, datetime

        from src.utils.lead_signals import auction_reference_date, derive_signals
        from src.utils.source_dates import is_auction_date_fallback
        # Before the signals: freshness reads this flag, so it must never be set
        # after them (Codex).
        object.__setattr__(
            self, "date_is_auction_date",
            is_auction_date_fallback(self.date_recorded, self.enrichment_data),
        )
        _now = datetime.now(UTC)
        # Two clocks on purpose: UTC for the tax signals (parity with the tax-filter
        # SQL), county-local for the auction countdown (a WA sale happens on the WA
        # calendar day). See lead_signals.AUCTION_TZ.
        sig = derive_signals(
            self, _now.date(), auction_today=auction_reference_date(_now)
        )
        object.__setattr__(self, "months_delinquent", sig["months_delinquent"])
        object.__setattr__(self, "wa_foreclosure_eligible", sig["wa_foreclosure_eligible"])
        object.__setattr__(self, "freshness_days", sig["freshness_days"])
        object.__setattr__(self, "contactability_score", sig["contactability_score"])
        object.__setattr__(self, "days_to_auction", sig["days_to_auction"])
        from src.scrapers.king_tax_state import shown_fields
        for field, value in shown_fields(self.enrichment_data, auction_reference_date(_now)).items():
            object.__setattr__(self, field, value)
        object.__setattr__(self, "enrichment_data", _public_enrichment(self.enrichment_data))
        if self.located_parcel_id is None and not self.parcel_id:
            from src.utils.located_parcel import located_parcel_id, located_parcel_match
            object.__setattr__(self, "located_parcel_id",
                               located_parcel_id(self.enrichment_data))
            object.__setattr__(self, "located_parcel_match",
                               located_parcel_match(self.enrichment_data))


class DuplicateSource(BaseModel):
    """One earlier run that a share of this job's duplicates was claimed by.

    `run_at` is when the claim was first made, which is the closest thing to a
    delivery timestamp that exists. It is stamped at claim time, before the
    source job finished, so it is honest to render as "your run on <date>" and
    dishonest to render as "delivered to you at <time>".

    `job_id` may name a job that has since been purged; the UI links to it only
    when `job_available` is true.
    """

    job_id: str | None = None
    run_at: datetime | None = None
    duplicate_count: int = 0
    job_available: bool = False


class AuctionCoverage(BaseModel):
    """Why this run's Auction Date / Principal Owing columns look the way they do.

    Auction data does not come from the county recorder. The recorder index carries
    the lead's identity only; the sale date and the sum owing exist in the published
    Notice of Trustee Sale, which RCW 61.24.040 puts in a newspaper 7-35 days before
    the sale, i.e. roughly two months AFTER the notice is recorded. So a run over
    recent recordings legitimately has nothing to show yet, and that is a completely
    different thing from "the source has nothing for this property".

    Computed from each lead's own recording date, not from a stored marker, so it is
    correct for runs that predate the missing-reason stamping.
    """

    matched: int = 0
    # Recorded too recently for a notice to have been published yet. Not a failure.
    awaiting_publication: int = 0
    # Past the publication window and still nothing in the cache for this property.
    no_notice_found: int = 0


class AlreadyDeliveredContacts(BaseModel):
    """Where the skip trace stands for this run's already-delivered leads.

    Delivered and traced are separate facts: a lead an earlier run delivered can still
    be looked up when this run has skip trace on. The buckets partition
    ``already_delivered_count`` exactly (same statement, same predicate), so they
    always add up to the tab's number. Read from ``results`` alone: the queue tables
    are worker-only, so whether an answer was bought now or reused is not reported.
    """

    # The buckets are disjoint and counted from their own predicates; only `unknown` is a
    # remainder. The leads table renders each row by the same rules (FE ContactStatus),
    # so a lead whose cell shows contacts is never counted as not looked up.
    found: int = 0          # 'hit', or a legacy 'not_attempted' row that carries a contact
    none_found: int = 0     # 'miss': the provider answered and had no contact
    looking: int = 0        # 'queued' / 'submitted': a lookup is on its way
    failed: int = 0         # 'errored': the lookup did not complete
    not_looked_up: int = 0  # 'not_attempted' with no contact: never asked
    removed: int = 0        # 'purged': aged contact data deleted by retention (no outcome implied)
    unknown: int = 0        # a status this API version does not know
    # NOT a bucket: how many of found + none_found were answered from this account's
    # earlier answer, with no new lookup bought (results.skip_trace_source, 097). Rows
    # settled before 097 carry no source and are not counted here.
    reused: int = 0


class ResultsPage(BaseModel):
    job_id: str
    total: int
    page: int
    page_size: int
    items: list[ResultRow]
    enriched_count: int = 0      # records with property_address filled
    enriching: bool = False       # True while background enrichment is running
    # NOT "all records before dedup", which it was documented as: it counts this
    # run's ACTIONABLE rows (an address, not over quota), after the save-time merge,
    # excluding superseded rows, read live, duplicates included. What the run found
    # in total is records_found; the rows between the two are `breakdown`.
    total_scraped: int = 0
    duplicate_count: int = 0     # records flagged as duplicate
    # The NEW-lead count: non-duplicate + actionable — the SAME PREDICATE
    # workers/tasks.py bills on and writes to jobs.record_count, so the results
    # page can show the number the jobs list / email / webhook show.
    # It is the same RULE, not a guaranteed-equal value: record_count is a
    # billing-time snapshot while this is a live count, so they legitimately
    # differ while a watchdog re-run has reset record_count to 0
    # (scheduler_helpers/health.py) and after any post-finalization repair or
    # address backfill that makes a stored row actionable. For a normally
    # finalized, untouched job the two agree (Codex review).
    # `total` deliberately differs (it INCLUDES duplicates, which stay visible so
    # a user can see what was scraped) — surfacing both is what stops a caller
    # from inferring one rule from the other and rendering "4" next to a list
    # that says "0". Unfiltered like total_scraped/duplicate_count: it describes
    # the scrape, not the current view filter.
    new_count: int = 0
    date_range_mode: str = ""    # rolling_90 | since_last_run | custom etc.
    # Most recent EARLIER job with visible leads (for the "view previous" link).
    # The "earlier" bound is load-bearing — see get_results.
    previous_job_id: str | None = None
    previous_job_run_at: datetime | None = None
    # Migration 089: which run(s) this job's duplicates were first claimed by,
    # read off the results rows (stamped at classification time), never from
    # delivered_records — the request path holds no privilege on that table and
    # its claims are mutable besides. Descending by count.
    #
    # Deliberately a LIST with an explicit unattributed count rather than one
    # id: a run's duplicates can come from several earlier runs, and every row
    # classified before 089 (plus any whose claim had already been released)
    # carries no provenance at all. Copy that names a single source run would
    # be guessing for those, which is the exact failure this whole change
    # exists to remove.
    duplicate_sources: list["DuplicateSource"] = []
    # Duplicates with no recoverable source run. If this equals duplicate_count,
    # the UI must fall back to wording that claims nothing about WHICH run.
    unattributed_duplicate_count: int = 0
    # Duplicates that were collapsed within THIS run (trustee_sale siblings on
    # one property) and were never previously delivered to anyone. Counted in
    # duplicate_count, but the copy for them is different.
    same_run_duplicate_count: int = 0
    # The already-delivered set, counted with EXACTLY the predicate the
    # ?category=already_delivered list pages through before any view filter
    # (job + user, actionable, tax cap, results_category), in the same statement
    # as the counts above. So the number on the tab is the `total` that view
    # returns unfiltered, and the CSV it downloads holds the same rows.
    already_delivered_count: int = 0
    # The rows with no property AND no mailing address (the breakdown's no_address
    # bucket), counted with the predicate ?category=no_address pages through before
    # any view filter, tax cap included. Read now, so it can be smaller than a
    # snapshot breakdown's no_address after a backfill or on a capped tax run.
    no_address_count: int = 0
    # The code violations this run held back (?category=not_qualified, same predicate,
    # before any view filter, tax cap included): marked at delivery, including those a
    # later run has since delivered. Matches the snapshot breakdown's not_qualified.
    not_qualified_count: int = 0
    # Of this run's NEW leads (?category=new, before view filters), how many were held at
    # the run and delivered later (late delivery). Read now; the run's own counts
    # (record_count, the breakdown) never move.
    late_delivered_count: int = 0
    # Skip-trace state of those same rows (see AlreadyDeliveredContacts).
    already_delivered_contacts: AlreadyDeliveredContacts = AlreadyDeliveredContacts()
    # NTS Tier 1: True if the JOB has ANY auction-matched lead (independent of the
    # current page/filter). The frontend gates the Auction Date / Default Owed
    # columns on this so they don't flicker by page when auction matches are sparse.
    has_auction_data: bool = False
    # How many of this run's leads have auction data, and why the rest do not.
    # None for record types where auction data never applies. The columns render for
    # every pre_foreclosure run (the record type IS the rule, so they can't vanish on
    # a run that matched zero), which means a run with no matches shows two full
    # columns of blanks and no way to tell "we failed" from "the notice cannot have
    # been published yet". This says which. See AuctionCoverage.
    auction_coverage: AuctionCoverage | None = None
    # The run-count breakdown (see RunBreakdown): the worker's snapshot when there is
    # one, else the same partition read live for a DONE run. None when the run has
    # not finished, or a live reading cannot reconcile. The counts above stay the
    # live, view-shaped numbers the tabs show.
    breakdown: RunBreakdown | None = Field(
        default=None,
        description=(
            "What happened to every record this run found: the snapshot frozen when it "
            "finished, else the same partition read now for a finished run (one job's "
            "rows only). Null when the run has not finished, a live reading cannot "
            "reconcile, or a stored snapshot is rejected (never replaced by a live one). "
            "`already_delivered` is ACCOUNT-WIDE (any earlier run of this account, by "
            "any scraper or record type) and RAW (no tax cap, no view filter), unlike "
            "`already_delivered_count` above, which is the tab's number."
        ),
    )
    breakdown_basis: BreakdownBasis | None = Field(
        default=None,
        description=(
            "`snapshot`: frozen at completion. `live`: counted now from the run's saved "
            "rows; later backfills move it. Null when `breakdown` is null."
        ),
    )


# ─── Contact lookups: the quote (Phase 1b-1c) ────────────────────────────────


class ContactLookupQuoteRequest(BaseModel):
    """Quote contact lookups for one results tab. The WHOLE tab: the page's
    search and view filters never apply to a quote."""

    model_config = {"extra": "forbid"}

    category: Literal["new", "already_delivered"] = "new"


class ContactLookupExcluded(BaseModel):
    """Leads examined and not offered, by reason (over the examined window)."""

    no_address: int
    placeholder: int
    settled_code_violation: int
    atip: int
    not_traceable: int


class ContactLookupPause(BaseModel):
    """Whether the daily lookup limit is pausing lookups for this account.

    `unknown` means the state could not be read right now, never "not paused".
    `advanced_resume_at` is `"never"` when address-only (advanced) lookups cannot
    run under the current limit at all; normal lookups may still run."""

    status: Literal["paused", "not_paused", "unknown"]
    normal_resume_at: datetime | None = None
    advanced_resume_at: datetime | Literal["never"] | None = None


class ContactLookupQuote(BaseModel):
    """What a "look up contacts" action on this tab would buy. NON-BINDING and an
    UPPER bound: `max_new_lookups` can only go down by the time the lookups run
    (an answer found meanwhile, or one the account already paid for, is reused at
    no charge), never up. The included allowance is re-read when lookups settle."""

    quote_id: str
    expires_at: datetime
    category: Literal["new", "already_delivered"]
    # Leads that would each start one new lookup (one billed lookup each, whether
    # it lands in the included allowance or is overage).
    max_new_lookups: int
    # Of those, address-only lookups (no confident owner name).
    advanced_count: int
    # Not-yet-looked-up leads this quote examined.
    examined: int
    truncated: bool
    # cap: 2,000 leads; credit_cap: a free trial's lookup allowance; scan_limit: a
    # safety bound on one request's work.
    truncated_reason: Literal["cap", "credit_cap", "scan_limit"] | None = None
    excluded: ContactLookupExcluded
    # Tab-wide counts, from each lead's lookup status.
    already_answered: int
    in_progress: int
    previously_attempted: int
    # Not-yet-looked-up leads past this quote's window: a later quote covers them.
    remaining: int
    # `trial`: a free trial, quoted up to its lifetime lookup allowance in CREDITS
    # (a normal lookup is 1, an address-only one 2). Credits the trial already used
    # lower it further when the lookups run; paid plans have no such cap.
    access: Literal["full", "trial"]
    trial_credit_allowance: int | None = None
    # Leads examined that did not fit the trial allowance.
    over_trial_allowance: int = 0
    included_lookups_remaining: int
    unit_price_cents: int
    currency: str
    pause: ContactLookupPause


class ContactLookupUnavailableDetail(BaseModel):
    code: Literal["contact_lookups_unavailable"]
    message: str


class ContactLookupUnavailableResponse(BaseModel):
    """Lookups are switched off, or a dependency is unreachable. Nothing was quoted."""

    detail: ContactLookupUnavailableDetail


# ─── Contact lookups: the confirm (Phase 1b-2d) ──────────────────────────────


class ContactLookupConfirmRequest(BaseModel):
    """Buy the lookups a quote offered. Idempotent on `quote_id`: confirming the same
    quote again returns the same action and buys nothing more."""

    model_config = {"extra": "forbid"}

    quote_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    category: Literal["new", "already_delivered"] = "new"


class ContactLookupAction(BaseModel):
    """A confirmed "look up contacts" action. `dispatching` means it is accepted and
    waiting for a worker; it moves on by itself. `quoted_count` is the most it can buy:
    leads answered or claimed elsewhere in the meantime are not bought again."""

    action_id: str
    status: Literal["dispatching", "running", "claimed", "settled", "failed", "expired"]
    quoted_count: int
    truncated: bool


class ContactLookupConfirmErrorDetail(BaseModel):
    code: Literal["quote_expired", "quote_unsupported", "quote_stale", "quote_mismatch",
                  "nothing_to_look_up", "run_not_finished"]
    message: str


class ContactLookupConfirmErrorResponse(BaseModel):
    """The confirm could not buy anything. Nothing was charged."""

    detail: ContactLookupConfirmErrorDetail


# ─── Contact lookups: the status (Phase 1b-2e) ───────────────────────────────

# Why an action is waiting, failed or expired, in the customer's words. `retrying`:
# it is handed back and tried again by itself. `under_review`: a lead's outcome needs a
# person to confirm it; nothing more is charged meanwhile. `other`: a reason this API
# does not name yet.
ContactLookupReason = Literal[
    "lookups_switched_off", "retrying", "plan_not_eligible", "account_inactive",
    "run_unavailable", "leads_changed", "not_started_in_time", "under_review", "other",
]


class ContactLookupOutcomes(BaseModel):
    """Every lead the action quoted, each in exactly one bucket; they add up to
    `quoted_count`. Only `found` and `not_found` count as billable lookups (taken from
    the included allowance first, then overage). `pending`: not decided yet;
    `in_progress`: bought and being looked up; `not_found_no_charge`: the provider could
    not match it and it was not billed; `reused_no_charge`: answered from an earlier
    lookup; `already_answered` / `already_in_progress`: answered or being looked up
    elsewhere, not bought again; `not_eligible`: no longer eligible when the lookups
    ran; `not_looked_up`: never sent, nothing charged."""

    pending: int = 0
    in_progress: int = 0
    found: int = 0
    not_found: int = 0
    not_found_no_charge: int = 0
    reused_no_charge: int = 0
    already_answered: int = 0
    already_in_progress: int = 0
    not_eligible: int = 0
    not_looked_up: int = 0


class ContactLookupStatus(BaseModel):
    """What a confirmed "look up contacts" action has bought so far. `settled`,
    `failed` and `expired` are final; poll every 5 seconds or slower until then.
    `billable` = `found + not_found`. `pause` is set only while lookups can still wait
    on the daily limit, else null."""

    action_id: str
    category: Literal["new", "already_delivered"]
    status: Literal["dispatching", "running", "claimed", "settled", "failed", "expired"]
    reason: ContactLookupReason | None = None
    quoted_count: int
    truncated: bool
    outcomes: ContactLookupOutcomes
    billable: int
    unit_price_cents: int
    currency: str
    created_at: datetime
    started_at: datetime | None = None
    claimed_at: datetime | None = None
    settled_at: datetime | None = None
    status_changed_at: datetime | None = None
    pause: ContactLookupPause | None = None
    # The server's clock when this status was read, so a client times waits against
    # the same clock as the timestamps above, never its own (a skewed client misjudges).
    as_of: datetime


class ContactLookupSummary(BaseModel):
    """One action of a run, for finding it again; its counts are on the status route."""

    action_id: str
    category: Literal["new", "already_delivered"]
    status: Literal["dispatching", "running", "claimed", "settled", "failed", "expired"]
    reason: ContactLookupReason | None = None
    quoted_count: int
    truncated: bool
    created_at: datetime
    settled_at: datetime | None = None


class ContactLookupList(BaseModel):
    """A run's newest contact-lookup actions (at most 20), newest first."""

    actions: list[ContactLookupSummary]


# ─── Live run (SSE) ───────────────────────────────────────────────────────────

class LogLine(BaseModel):
    id: str
    level: str           # info | success | warning | error
    message: str
    created_at: datetime

    model_config = {"from_attributes": True}


# ─── County connectors ────────────────────────────────────────────────────────

class ConnectorCreate(BaseModel):
    county: str = Field(max_length=64)
    state: str = Field(max_length=16)
    record_types: list[str] = Field(max_length=20)
    base_url: str = Field(max_length=2000)
    scraper_mode: str = Field(
        default="template", max_length=16,
        description="'template', the only mode this endpoint creates: the scraper is "
                    "picked from base_url's recorder platform.",
    )
    gis_endpoint: str | None = Field(default=None, max_length=2000)  # Free ArcGIS REST API URL
    assessor_url: str | None = Field(default=None, max_length=2000)  # County assessor website

    @field_validator("state")
    @classmethod
    def state_uppercase(cls, v: str) -> str:
        v = v.strip().upper()
        if len(v) != 2:
            raise ValueError("state must be a 2-letter code")
        return v

    @field_validator("county")
    @classmethod
    def county_lowercase(cls, v: str) -> str:
        return v.lower().strip()

    @field_validator("record_types")
    @classmethod
    def bound_record_types(cls, v: list[str]) -> list[str]:
        if any(len(rt) > 64 for rt in v):
            raise ValueError("invalid record_type value")
        return v


class ConnectorResponse(BaseModel):
    id: str
    county: str
    state: str
    record_types: list[str]
    scraper_mode: str  # template | manual
    render_mode: str
    base_url: str
    gis_endpoint: str | None = None
    assessor_url: str | None = None
    health_status: str
    max_date_range_days: int | None = None  # null = unlimited
    last_checked: datetime | None
    active: bool
    # Phase 2b: pre-foreclosure doc-type selector metadata (from the capability
    # registry), present only for counties that support selection. Populated by
    # the /connectors handler, not the ORM. None = no selector (legacy/hidden).
    pre_foreclosure_doc_types: dict[str, Any] | None = None
    # Phase B: how this county's doc-type selection is enforced and how confident we
    # are. method: "checkbox"/"search_text" (server-side, the portal filters) vs
    # "keyword" (client-side text match after a broad fetch). confidence: "verified"
    # (server-side, live-verified) vs "keyword" (best-effort text match). Lets the UI
    # honestly distinguish a true portal filter from a post-collection text filter.
    # Both None when the county does not support selection. Additive — the checkbox
    # map above is unchanged, so existing clients keep working.
    pre_foreclosure_doc_type_method: str | None = None
    pre_foreclosure_doc_type_confidence: str | None = None
    # SHOW (read-only): what document types / dataset this connector collects, per
    # record type, for the wizard's "documents collected" display. Shape per record
    # type: {kind: "document_type"|"dataset", items: [{label, exact}], note}.
    # Populated by the /connectors handler from each scraper's collection_scope().
    # None when no record type declares a scope. Distinct from the SELECT-capability
    # field pre_foreclosure_doc_types above.
    collection_scope_by_record_type: dict[str, Any] | None = None

    model_config = {"from_attributes": True}


# ─── Segments: combine / overlap (Phase 3) ────────────────────────────────────

# Record types are DB-driven (county_connectors.record_types) and open-ended —
# new connectors add new slugs (e.g. death_certificate). So segment requests are
# validated by SHAPE, not against a closed enum, matching ConnectorCreate's
# bound_record_types convention; an unknown slug simply yields no overlap rather
# than a 422 for a type the system actually supports (Codex review).
_RECORD_TYPE_SLUG = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


class SegmentIntersectionRequest(BaseModel):
    """Intersection ('on both lists'): properties a user has on ALL of the
    selected record-type lists. STRONG-IDENTITY ONLY (parcel/address match);
    weak name/date rows are excluded by design (see property_identity).

    record_types must be 2+ distinct slugs — a single list cannot 'overlap'
    itself. counties is an optional lowercase filter.
    """
    record_types: list[str] = Field(min_length=2, max_length=10)
    counties: list[str] | None = Field(default=None, max_length=100)
    # Optional filing-date window (migration 049 date_recorded_parsed). lookback_days
    # is the preset path (server derives filing_from = today - days); filing_from/to
    # is the custom path (explicit wins if both supplied). When ANY is set, rows with
    # an unparseable/NULL filing date are excluded and reported via
    # excluded_no_date_count. None everywhere = today's all-time behavior (unchanged).
    lookback_days: int | None = Field(default=None, ge=1, le=3660)
    filing_from: date | None = None
    filing_to: date | None = None

    @field_validator("record_types")
    @classmethod
    def validate_record_types(cls, v: list[str]) -> list[str]:
        cleaned = sorted({t.strip().lower() for t in v if t and t.strip()})
        if len(cleaned) < 2:
            raise ValueError("intersection requires at least 2 distinct record types")
        bad = [t for t in cleaned if not _RECORD_TYPE_SLUG.match(t)]
        if bad:
            raise ValueError(f"invalid record_type value(s): {', '.join(bad)}")
        return cleaned

    @field_validator("counties")
    @classmethod
    def clean_counties(cls, v: list[str] | None) -> list[str] | None:
        if not v:
            return None
        cleaned = sorted({c.strip().lower() for c in v if c and c.strip()})
        if any(len(c) > 64 for c in cleaned):
            raise ValueError("invalid county value")
        return cleaned or None

    @model_validator(mode="after")
    def _check_filing_window(self) -> "SegmentIntersectionRequest":
        # Reject an inverted explicit window (Codex P2). lookback_days vs explicit
        # filing_from/to precedence is resolved in the route (explicit wins) — see
        # _resolve_filing_window in routes/segments.py.
        if self.filing_from and self.filing_to and self.filing_from > self.filing_to:
            raise ValueError("filing_from must be on or before filing_to")
        return self


class SegmentLeadRow(BaseModel):
    """One representative lead per dedup bucket (best row chosen by the window
    function). `identity_strength` is "strong" for intersection (always) and
    per-row for union (strong = parcel/address match, weak = name/date)."""
    id: str
    date_recorded: str | None = None
    party_name: str | None = None
    parcel_id: str | None = None
    property_address: str | None = None
    mailing_address: str | None = None
    county: str | None = None
    state: str | None = None
    phone: str | None = None
    phone_type: str | None = None
    email: str | None = None
    matched_record_types: list[str]
    overlap_count: int
    identity_strength: str = "strong"
    # Same meaning as ResultRow.date_is_auction_date: show date_recorded as blank.
    date_is_auction_date: bool = False
    # Same meaning as ResultRow.owner_name_pending, for the row shown.
    owner_name_pending: bool = False


class SegmentIntersectionResponse(BaseModel):
    mode: str = "intersection"
    # SAY SO (design): intersection is strong-identity only.
    identity_strength: str = "strong"
    record_types: list[str]
    counties: list[str] | None = None
    property_count: int
    truncated: bool = False  # preview cap reached — export for the full set
    # Rows skipped because their filing date was unparseable/NULL. Only nonzero
    # when a filing-date window is active (windowed queries require a real date).
    excluded_no_date_count: int = 0
    rows: list[SegmentLeadRow]


class SegmentUnionRequest(BaseModel):
    """Union ('combine'): every lead a user has on ANY of the selected
    record-type lists, merged into one INCLUSIVE deduped set — strong rows
    deduped by property_key, weak rows by dedup_hash, rows with neither kept as
    singletons. NO lead is ever silently dropped (contrast intersection, which
    is strong-only). 1+ distinct slug (combining one list just dedupes it across
    counties/jobs). counties is an optional lowercase filter.
    """
    record_types: list[str] = Field(min_length=1, max_length=10)
    counties: list[str] | None = Field(default=None, max_length=100)
    # Optional filing-date window — see SegmentIntersectionRequest (same semantics).
    lookback_days: int | None = Field(default=None, ge=1, le=3660)
    filing_from: date | None = None
    filing_to: date | None = None

    @field_validator("record_types")
    @classmethod
    def validate_record_types(cls, v: list[str]) -> list[str]:
        cleaned = sorted({t.strip().lower() for t in v if t and t.strip()})
        if len(cleaned) < 1:
            raise ValueError("union requires at least 1 record type")
        bad = [t for t in cleaned if not _RECORD_TYPE_SLUG.match(t)]
        if bad:
            raise ValueError(f"invalid record_type value(s): {', '.join(bad)}")
        return cleaned

    @field_validator("counties")
    @classmethod
    def clean_counties(cls, v: list[str] | None) -> list[str] | None:
        if not v:
            return None
        cleaned = sorted({c.strip().lower() for c in v if c and c.strip()})
        if any(len(c) > 64 for c in cleaned):
            raise ValueError("invalid county value")
        return cleaned or None

    @model_validator(mode="after")
    def _check_filing_window(self) -> "SegmentUnionRequest":
        # Reject an inverted explicit window (Codex P2). Precedence (explicit wins
        # over lookback_days) resolved in routes/segments.py._resolve_filing_window.
        if self.filing_from and self.filing_to and self.filing_from > self.filing_to:
            raise ValueError("filing_from must be on or before filing_to")
        return self


class SegmentUnionResponse(BaseModel):
    mode: str = "union"
    # Mixed identity — per-row identity_strength on each lead (not segment-level).
    record_types: list[str]
    counties: list[str] | None = None
    lead_count: int
    truncated: bool = False  # preview cap reached — export for the full set
    # Rows skipped because their filing date was unparseable/NULL. Only nonzero
    # when a filing-date window is active (windowed queries require a real date).
    excluded_no_date_count: int = 0
    rows: list[SegmentLeadRow]


# ─── Notifications (Phase 2b) ─────────────────────────────────────────────────

class NotificationResponse(BaseModel):
    id: str
    type: NotificationType
    job_id: str | None = None
    detail: dict | None = None
    read_at: datetime | None = None
    created_at: datetime
    model_config = {"from_attributes": True}


class NotificationListResponse(BaseModel):
    items: list[NotificationResponse]
    unread_count: int


class ReadAllResponse(BaseModel):
    updated: int


# ─── Billing usage / run eligibility ──────────────────────────────────────────

class RunEligibilityResponse(BaseModel):
    """Whether the account may start billable work (``src.api.quota.run_eligibility``).

    Account-level codes only. ``resumes_at`` is set only for an ``over_limit``
    account whose quota will reset by itself; ``frozen`` and ``ended`` need
    the customer to act, so they never carry one.
    """

    can_run: bool
    code: Literal["frozen", "ended", "over_limit"] | None = None
    message: str | None = None
    resumes_at: datetime | None = None
    model_config = {"from_attributes": True}

    @model_validator(mode="after")
    def _consistent(self) -> "RunEligibilityResponse":
        if self.can_run:
            if self.code is not None or self.message is not None or self.resumes_at is not None:
                raise ValueError("an eligible account carries no code, message or resumes_at")
        else:
            if self.code is None or not self.message:
                raise ValueError("a refusal carries a code and a message")
            if self.resumes_at is not None and self.code != "over_limit":
                raise ValueError("only over_limit resumes by itself")
        return self


class UsageResponse(BaseModel):
    """``GET /billing/usage``: record quota over the EFFECTIVE entitlement window.

    Every field is what the gate and the next charge will act on, not the
    stored columns a lazy rollover has not caught up with yet.
    """

    plan: str
    records_used: int
    # The limit the gate enforces. -1 = unlimited.
    records_limit: int
    # None when unlimited.
    records_remaining: int | None
    percent_used: float
    period_start: datetime
    # When the quota resets. None when paid access ends at or before the
    # window end: that boundary ends the subscription, it does not reset it.
    next_reset_at: datetime | None
    period_basis: Literal["entitlement_month_utc"]
    # A downgrade that takes effect at next_reset_at; the customer keeps the
    # plan they paid for until then.
    pending_plan: str | None
    pending_records_limit: int | None
    payment_state: Literal["ok", "frozen"]
    entitlement_ends_at: datetime | None
    run_eligibility: RunEligibilityResponse


# ─── Analytics (Phase 3) ──────────────────────────────────────────────────────

class TrendPoint(BaseModel):
    date: str  # ISO date (YYYY-MM-DD) in ANALYTICS_TIMEZONE
    leads: int
    # Of `leads`, those from a scraper's first productive run (see FirstRun).
    first_run_leads: int = 0


class RecordTypeCount(BaseModel):
    record_type: str  # 'probate' | ... | 'unknown'
    leads: int


class CountyCount(BaseModel):
    county: str  # lowercased county, or 'other' / 'unknown'
    state: str | None  # uppercased 2-letter, None for 'other'/'unknown' buckets
    leads: int


class FirstRunDay(BaseModel):
    date: str  # ISO local date inside the window
    leads: int  # this entry's first-run leads on that day (always > 0)


class FirstRun(BaseModel):
    """Leads in the window from a scraper's FIRST PRODUCTIVE RUN: the scraper's
    earliest-created DONE job with at least one qualifying lead, all time. Such a
    run usually loads a backlog, so the dashboard can tell it from the steady flow.
    Recomputed on every read from the leads that qualify now. One entry per
    county + state + record type (two scrapers with the same three are merged)."""
    county: str | None  # lowercased; None when the scraper's county is missing
    state: str | None  # uppercased
    record_type: str  # 'unknown' when missing
    first_day: str  # ISO local date of the run's first lead INSIDE the window
    leads: int  # the run's leads inside the window
    # The same leads by local day, ascending, days with none left out. A day's
    # entries across first_runs add up to that day's trend first_run_leads, so the
    # chart can name what a day's first-run leads came from. first_day is the first
    # entry's date and leads their sum; merged scrapers' first runs can fall on
    # different days, and one run can span midnight.
    days: list[FirstRunDay] = Field(default_factory=list)


class PeriodTotals(BaseModel):
    start: str  # ISO local date, inclusive
    end: str  # ISO local date, inclusive
    leads: int
    first_run_leads: int  # of `leads`, those from scrapers' first productive runs


class OngoingComparison(BaseModel):
    """Leads NOT from first runs ("ongoing") in the window's last complete days
    against the same number of days before them. `current` ends yesterday, so a
    day still filling never reads as a drop; the window's headline figures still
    include today. history_complete: the account's earliest first productive run
    (of a scraper with leads in either period) was queued on or before
    previous.start, so a scraper was delivering for the whole baseline."""
    current: PeriodTotals
    previous: PeriodTotals
    history_complete: bool


class SkipTraceStats(BaseModel):
    total: int
    enriched: int  # skip_trace_status == 'hit' (trace found contact)
    phone_pct: int  # 0-100, share of total with a primary phone
    email_pct: int  # 0-100, share of total with a primary email


class AnalyticsSummary(BaseModel):
    window_days: int
    timezone: str
    trend: list[TrendPoint]  # dense, zero-filled, today inclusive
    by_record_type: list[RecordTypeCount]
    by_county: list[CountyCount]
    skip_trace: SkipTraceStats
    # first_day asc, then leads desc, then county/state/type (missing last)
    first_runs: list[FirstRun] = Field(default_factory=list)
    ongoing_comparison: OngoingComparison | None = None
