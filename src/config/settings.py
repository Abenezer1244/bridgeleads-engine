import uuid
from pathlib import Path
from typing import ClassVar, Literal

from pydantic import Field, ValidationInfo, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    # ─── Paths ────────────────────────────────────────────────────────────────
    BASE_DIR: ClassVar[Path] = Path(__file__).parent.parent.parent
    DATA_DIR: ClassVar[Path] = BASE_DIR / "data"
    EXPORTS_DIR: ClassVar[Path] = DATA_DIR / "exports"
    LOGS_DIR: ClassVar[Path] = BASE_DIR / "logs"

    # ─── Database ─────────────────────────────────────────────────────────────
    # RLS cutover (Phase 3) target roles:
    #   DATABASE_URL       → bridgeleads_app    (FastAPI request traffic)
    #   DATABASE_URL_SYNC  → bridgeleads_system (Celery workers / scheduler)
    #   DATABASE_URL_MIGRATE → owner/DDL role, Alembic only (optional; falls back
    #     to DATABASE_URL_SYNC pre-cutover — see alembic/env.py). Read directly
    #     by alembic/env.py via os.getenv; declared here for documentation and so
    #     pydantic-settings does not reject it from the environment.
    DATABASE_URL: str
    DATABASE_URL_SYNC: str
    DATABASE_URL_MIGRATE: str = ""

    # ─── Redis ────────────────────────────────────────────────────────────────
    REDIS_URL: str
    # SECURITY (M1): verify the Redis server's TLS certificate by default.
    # Overridable via env ONLY for a deployment whose broker presents a
    # non-publicly-trusted cert. "none" disables MITM protection — avoid.
    REDIS_SSL_CERT_REQS: str = "required"
    REDIS_SSL_CA_CERTS: str = ""  # optional explicit CA bundle path
    # Socket connect/read timeout of the request-path Redis clients (rate limiter,
    # auth hardening): a stalled Redis fails in seconds instead of hanging every
    # request. Kept ABOVE the 2 s deadlines those clients run under a users row
    # lock, so the deadline's 503 still wins there (see the validator).
    REDIS_REQUEST_TIMEOUT_S: float = 3.0
    # After a failed connect to Redis, the request-path clients fail fast for this many
    # seconds instead of reconnecting per call (src/utils/redis_breaker.py).
    REDIS_BREAKER_OPEN_S: float = 5.0
    # Socket timeout of Celery's broker and result-backend connections (workers,
    # beat, and every API publish).
    BROKER_SOCKET_TIMEOUT_S: float = 10.0

    # ─── Security ─────────────────────────────────────────────────────────────
    SECRET_KEY: str
    # Field-level encryption key for sensitive DB columns (MFA TOTP secret now;
    # H3 PII later). One or more urlsafe-base64 Fernet keys, comma-separated
    # (first = encrypt, all = decrypt, for rotation). Generate:
    #   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
    # If blank, src/utils/crypto.py derives a key from SECRET_KEY via HKDF
    # (works out-of-the-box; provision a dedicated key to decouple from JWT
    # signing + enable rotation).
    FIELD_ENCRYPTION_KEY: str = ""

    @field_validator("FIELD_ENCRYPTION_KEY")
    @classmethod
    def field_encryption_key_must_be_valid(cls, v: str) -> str:
        """Fail fast at config load on a malformed key, rather than at the first
        encrypt/decrypt call. Blank is allowed (HKDF-from-SECRET_KEY fallback)."""
        raw = (v or "").strip()
        if not raw:
            return v
        from cryptography.fernet import Fernet
        for key in (k.strip() for k in raw.split(",") if k.strip()):
            try:
                Fernet(key)
            except Exception as exc:
                raise ValueError(
                    "FIELD_ENCRYPTION_KEY contains an invalid Fernet key "
                    "(need urlsafe-base64 32-byte key(s), comma-separated). "
                    "Generate: python -c \"from cryptography.fernet import Fernet; "
                    "print(Fernet.generate_key().decode())\""
                ) from exc
        return v

    # Dedicated, STABLE key for the deterministic HMAC blind index over
    # User.email (H3). MUST be independent of FIELD_ENCRYPTION_KEY: rotating the
    # Fernet key (MultiFernet) must NOT change the blind-index key, or every
    # stored email_hmac stops matching and all logins break. Rotating this key
    # requires a dual-index re-backfill — never rotate it casually. If blank,
    # src/utils/crypto.py derives a key from SECRET_KEY via HKDF (dev fallback;
    # provision a dedicated key in production before strict cutover). Generate:
    #   python -c "import secrets; print(secrets.token_urlsafe(32))"
    BLIND_INDEX_KEY: str = ""

    # Privacy suppression keyring (compliance audit 2026-11, Phase 6 design, section 5).
    # Keyed HMACs identify a person in a suppression rule without storing the name or
    # address. Dedicated and VERSIONED, unlike BLIND_INDEX_KEY, so it can rotate: a
    # rule records the version it was keyed under, and during a rotation rules carry
    # HMACs under both. Format: "v1:<secret>[,v2:<secret>...]"; the current version
    # signs new rules, every listed version still matches. Blank = derived from
    # SECRET_KEY via HKDF, allowed only when ENVIRONMENT is development/dev/local/
    # test/testing AND PII_ENCRYPTION_STRICT is off (anything else, "staging"
    # included, refuses to start keying).
    # Nothing reads it in production until Phase 6 ships. Generate a secret:
    #   python -c "import secrets; print(secrets.token_urlsafe(32))"
    PRIVACY_HMAC_KEYS: str = ""
    PRIVACY_HMAC_CURRENT_VERSION: str = "v1"
    # Public API keys (src/api/public_keys.py). Server-side pepper for the HMAC each
    # key is stored as, so a leaked api_keys table cannot be checked offline.
    # VERSIONED like PRIVACY_HMAC_KEYS: "v1:<secret>[,v2:<secret>...]"; new keys use
    # the current version, every listed version still verifies (rotate by adding v2,
    # switching the current version, and dropping v1 once v1 keys are revoked).
    # Blank = derived from SECRET_KEY, allowed only in development/test without
    # PII_ENCRYPTION_STRICT; anywhere else key minting and key checks fail closed.
    # Generate: python -c "import secrets; print(secrets.token_urlsafe(32))"
    API_KEY_PEPPERS: str = Field(default="", repr=False)
    API_KEY_PEPPER_CURRENT_VERSION: str = "v1"
    # The public API (/api/v1). Off: every /api/v1 path answers 404 before any auth or
    # SQL. On: the boot refuses to start without a valid API key pepper keyring. Stays
    # off until the rollout prerequisites are met.
    PUBLIC_API_ENABLED: bool = False
    # Who may use it, of the accounts whose plan has it: user ids, comma-separated, or "*"
    # for all of them. Needed while the switch is on: a service missing it would drop
    # customers' webhooks as not entitled, so it refuses to start instead.
    PUBLIC_API_ALLOWED_ACCOUNTS: str = ""
    # The operator half of the privacy-suppression activation guard (Phase 6 design,
    # section 8; src/privacy/activation.py). A rule can be activated only when this
    # AND the enforcement version the code implements both reach the required
    # version, so raising this alone enables nothing. Leave 0 until P7 ships; the
    # database (migration 125) refuses any active rule regardless until then.
    PRIVACY_ENFORCEMENT_VERSION: int = 0
    # The public privacy-request form, POST /privacy/requests (Phase 6 P8). Off (404)
    # until the page copy has counsel's review (D9) and the legal mailbox exists.
    PRIVACY_INTAKE_ENABLED: bool = False
    # California DROP (Delete Act) list pulls (P9 foundation, src/workers/privacy_drop.py).
    # Whether BridgeLeads must register as a data broker and process DROP is counsel's
    # decision (D8). Nothing runs unless DROP_ENABLED is true AND DROP_API_KEY is set.
    # The key is issued in the DROP Data Broker Portal: env only, never logged.
    # DROP_BASE_URL: production https://api.drop.privacy.ca.gov, or the sandbox
    # https://api.drop.privacy.ca.gov/sandbox; any other URL is refused.
    DROP_ENABLED: bool = False
    DROP_API_KEY: str = Field(default="", repr=False)
    DROP_BASE_URL: str = "https://api.drop.privacy.ca.gov"
    # Terms / Privacy acceptance (compliance Phase 3d, src/api/legal_acceptance.py).
    # LEGAL_ACCEPTANCE_REQUIRED: signup and verify-email refuse (422) a submission
    # without exactly the current versions. LEGAL_REACCEPT_ENFORCED: signed-in calls
    # (sessions and API keys) from an account that has not accepted the current
    # versions get 403 legal_acceptance_required, except the exempt routes. Turn on
    # only after the frontend shows the acceptance dialog.
    LEGAL_ACCEPTANCE_REQUIRED: bool = False
    LEGAL_REACCEPT_ENFORCED: bool = False

    # H3 PII encryption read mode. While False (tolerant), decrypt_field() treats
    # any value that is not a valid fe1:-prefixed Fernet token as legacy
    # plaintext and returns it as-is — required during the backfill window. Flip
    # to True (strict) ONLY after the backfill verification script reports zero
    # unencrypted in-scope PII rows: strict mode raises on any non-ciphertext,
    # closing the "plaintext silently accepted forever" gap.
    PII_ENCRYPTION_STRICT: bool = False

    @field_validator("SECRET_KEY")
    @classmethod
    def secret_key_must_be_strong(cls, v: str) -> str:
        insecure = {"changeme", "secret", "CHANGE_THIS_TO_A_LONG_RANDOM_SECRET_KEY_AT_LEAST_32_CHARS"}
        if v in insecure or len(v) < 32:
            raise ValueError(
                "SECRET_KEY must be at least 32 characters and not a default value. "
                "Generate one with: python -c \"import secrets; print(secrets.token_hex(32))\""
            )
        return v

    # ─── Cloudflare R2 ────────────────────────────────────────────────────────
    # Two ways to talk to R2 are supported, in priority order from
    # data_exporter.get_download_url():
    #   1. R2_PUBLIC_URL: if set AND R2_ALLOW_PUBLIC_URLS=true, exports are
    #      returned as direct public URLs (no presigning, no expiry). Exports
    #      contain seller PII, so this is OFF unless BOTH are set — a single
    #      stray R2_PUBLIC_URL must not silently make the bucket world-linkable.
    #   2. R2_ENDPOINT_URL + R2_ACCESS_KEY_ID + R2_SECRET_ACCESS_KEY:
    #      S3-compatible presigning via boto3. THIS IS THE PRODUCTION
    #      PATH today on Railway — do not delete it as "legacy" without
    #      first migrating prod to either path 1 or path 3.
    #   3. R2_ACCOUNT_ID + R2_API_TOKEN: Cloudflare R2 native API
    #      presigning. Reserved for future migration off boto3.
    R2_ENDPOINT_URL: str = ""           # S3-compatible endpoint (production)
    R2_ACCESS_KEY_ID: str = ""          # S3-compatible access key (production)
    R2_SECRET_ACCESS_KEY: str = ""      # S3-compatible secret key (production)
    R2_ACCOUNT_ID: str = ""             # Cloudflare account ID (R2 native API)
    R2_API_TOKEN: str = ""              # Cloudflare API token with Workers R2 Storage Edit
    R2_BUCKET_NAME: str = "bridgeleads-exports"
    R2_PUBLIC_URL: str = ""
    # Explicit opt-in for the public-URL path above. Default False so exports
    # stay behind presigned/streamed URLs (PII). Only set true if the bucket is
    # deliberately public-read AND that's acceptable for the data.
    R2_ALLOW_PUBLIC_URLS: bool = False

    # ─── Stripe ───────────────────────────────────────────────────────────────
    STRIPE_SECRET_KEY: str = ""
    STRIPE_WEBHOOK_SECRET: str = ""
    # Bound on every Stripe API call (src/config/stripe_client.py). The SDK
    # default is 80s with 2 retries, about four minutes for one call, and the
    # billing webhooks make their calls while holding a user's row lock. A
    # retried POST reuses the SDK's idempotency key, so a retry cannot
    # create a second object.
    STRIPE_TIMEOUT_SECONDS: int = 10
    STRIPE_MAX_NETWORK_RETRIES: int = 1
    STRIPE_PRICE_PRO: str = ""
    STRIPE_PRICE_BUSINESS: str = ""
    STRIPE_PRICE_AGENCY: str = ""
    # Annual (yearly-interval) Stripe Price IDs — wired into checkout so the
    # ~20%-off annual prepay shown on /plans is actually buyable, not display-only.
    STRIPE_PRICE_PRO_ANNUAL: str = ""
    STRIPE_PRICE_BUSINESS_ANNUAL: str = ""
    STRIPE_PRICE_AGENCY_ANNUAL: str = ""
    STRIPE_PRODUCT_PRO: str = ""
    STRIPE_PRODUCT_BUSINESS: str = ""
    STRIPE_PRODUCT_AGENCY: str = ""
    # Plan prices that are no longer sold but still carry subscriptions, so the
    # webhooks keep recognising them. Comma-separated `price_id:plan:interval`,
    # e.g. "price_abc:agency:month". Needed when a plan price is re-issued on a
    # new Product (a Stripe price cannot move products): the single-customer
    # promotion coupon must apply to a product that sells no yearly price.
    # Recognised for existing subscriptions only, never offered at checkout.
    STRIPE_LEGACY_PLAN_PRICES: str = ""
    # Sprint 4: Stripe metered billing for skip-trace lookups
    STRIPE_PRODUCT_SKIP_TRACE: str = ""
    STRIPE_METER_SKIP_TRACE: str = ""
    STRIPE_METER_EVENT_NAME_SKIP_TRACE: str = "skip_trace_lookup"
    # Metered ("usage-based") Prices on the skip-trace meter, one per tier.
    # These are ATTACHED to the subscription at checkout: a Stripe MeterEvent
    # only becomes an invoice line when the customer's subscription carries an
    # item priced against that meter. They existed and were set in production
    # for months while nothing read them, so every over-quota lookup was
    # counted, metered, and free.
    STRIPE_PRICE_SKIP_TRACE_PRO: str = ""
    STRIPE_PRICE_SKIP_TRACE_BUSINESS_OVERAGE: str = ""
    STRIPE_PRICE_SKIP_TRACE_AGENCY_OVERAGE: str = ""
    # Stripe requires every item in one subscription to share a recurring
    # interval, and the three above are monthly. An ANNUAL plan therefore
    # needs its own yearly metered price or checkout fails outright. Empty =
    # not provisioned yet, and an annual checkout stays unmetered rather than
    # breaking: see _metered_skip_trace_price().
    STRIPE_PRICE_SKIP_TRACE_PRO_ANNUAL: str = ""
    STRIPE_PRICE_SKIP_TRACE_BUSINESS_ANNUAL: str = ""
    STRIPE_PRICE_SKIP_TRACE_AGENCY_ANNUAL: str = ""
    # Bundled monthly quotas by plan — the webhook ingest reports usage
    # only for lookups BEYOND these quotas. Below the quota, the user is
    # not billed per-trace (the cost is absorbed into the base plan price).
    SKIP_TRACE_BUNDLED_QUOTAS: ClassVar[dict[str, int]] = {
        "starter": 0,
        "pro": 250,        # 250 included/month (2026-06 strategy), then $0.08/trace
        "business": 1000,  # Business gets 1000 free/month, then $0.08/trace
        "agency": 2000,    # Agency gets 2000 free/month, then $0.05/trace
    }

    # Per-tier entitlement enforcement (value-metric: county access + record-type
    # gating — see src/api/entitlements.py + src/config/constants.py). Default
    # FALSE = audit/log-only: the validator computes would-block violations and
    # logs them but does NOT 402, so we ship the infrastructure + measure impact
    # without reversing the "all paid plans access all counties" marketing or
    # locking out existing accounts. Flip per-service (api+worker) ONLY after the
    # pricing/UI/copy land and existing accounts are intentionally grandfathered.
    ENTITLEMENT_ENFORCEMENT: bool = False
    # ...except in production, where UNSET means ON (audit #5, D5-02): a new service
    # or environment that misses the variable must not silently fall back to
    # audit-only gates. An explicit ENTITLEMENT_ENFORCEMENT=false still wins.
    # See _entitlement_enforcement_fails_closed_in_production below.

    # ─── Email ────────────────────────────────────────────────────────────────
    RESEND_API_KEY: str = ""
    # The VERIFIED Resend sending address. Changing it breaks SPF/DKIM/DMARC
    # alignment and provider verification — do not edit without re-verifying the
    # domain in Resend.
    EMAIL_FROM: str = "leads@bridgeleads.io"
    # Display name recipients see in their inbox. Without it the From header is a
    # bare address and Gmail falls back to rendering the local part ("leads"),
    # which is what shipped. Composed into the From header by
    # src/utils/email_layout.from_header() — the ONLY place that builds it.
    EMAIL_FROM_NAME: str = "BridgeLeads"
    # Where a recipient's reply lands. Separate from EMAIL_FROM on purpose: the
    # From address is the deliverability-verified sender, this is the human
    # inbox our footers point at. Empty = omit the Reply-To header entirely
    # (replies then go to EMAIL_FROM).
    EMAIL_REPLY_TO: str = "support@bridgeleads.io"
    # Support address printed in email footers / help copy.
    SUPPORT_EMAIL: str = "support@bridgeleads.io"
    # The business's valid physical postal address, printed in the footer of every
    # COMMERCIAL email (CAN-SPAM, 15 U.S.C. 7704(a)(5)). Empty = commercial email
    # (welcome, nudges, trial-ending upsell) is HELD, not sent, and ops is alerted:
    # it cannot be sent lawfully without it (owner decision 2026-11-04). Security
    # and account emails are unaffected. One line, e.g. "Name, 1 Main St, City, ST 00000".
    COMPANY_POSTAL_ADDRESS: str = ""

    # Registration email-verification flow (anti-enumeration). Default FALSE =
    # legacy behavior: /auth/register creates the account immediately and returns
    # session tokens (201), so a deploy of this backend is a NO-OP until the flag
    # is flipped. When TRUE, register is enumeration-safe: it returns the SAME
    # neutral 200 for a new vs existing email, stores the signup in
    # pending_registrations (NOT a real users row — closes account-squatting),
    # and the account is created only when the emailed verification link is
    # redeemed at /auth/verify-email. Flip ONLY after the frontend signup +
    # verify pages ship (the new flow returns no tokens, so the old frontend
    # would break on signup with the flag on).
    EMAIL_VERIFICATION_ENABLED: bool = False

    # ─── App ──────────────────────────────────────────────────────────────────
    DEBUG: bool = False
    ENVIRONMENT: str = "production"
    # RLS enforcement gate (REDTEAM T2). Default False = advisory-only: startup
    # LOGS if the DB role bypasses RLS but still boots (today's behavior — the
    # production role currently has BYPASSRLS and worker paths depend on it).
    # Set True ONLY after the staged RLS cutover (non-BYPASSRLS role +
    # per-transaction GUC reapply + a system RLS policy for system_sync_session,
    # the deferred HIGH-2 work); with it on, the API + workers REFUSE to boot on
    # a bypassing role. Enabling it before the cutover WILL break scrapes/ingest.
    RLS_ENFORCE: bool = False
    FRONTEND_URL: str = "https://bridgeleads.io"
    # Public base URL of THIS API (the host serving /jobs/{id}/download).
    # Delivery emails/webhooks send a revocable app download-token link built on
    # it. Empty = no delivery link at all (the delivery fails loudly); there is no
    # raw storage-presign fallback, which no sign-out could revoke.
    API_BASE_URL: str = ""
    ALLOWED_ORIGINS: str = "https://bridgeleads.io,https://app.bridgeleads.io,https://bridgeleads-web.vercel.app"
    # Number of trusted reverse-proxy hops in front of the API (each appends one
    # entry to X-Forwarded-For). Railway/Fly = 1. Used by the rate limiter to
    # take the real client IP from the RIGHT of the XFF chain (rate_limit I1).
    TRUSTED_PROXY_HOPS: int = 1
    # Shared secret the web app's server-side auth route sends so its
    # X-BL-Client-IP assertion is trusted (rate_limit.client_ip). Server-only on
    # both sides; >= 32 chars. "new,old" accepts both during a rotation. Empty =
    # no assertion is ever trusted.
    BFF_SHARED_SECRET: str = ""
    # Value the Cloudflare Transform Rule sets in X-BL-Edge-Secret for the API
    # hostname (rate_limit._edge_client_ip, K1). With a match, CF-Connecting-IP is
    # the client IP. Server-only; >= 32 chars; "new,old" during a rotation;
    # independent of BFF_SHARED_SECRET. Empty = Cloudflare's header never trusted.
    EDGE_SHARED_SECRET: str = ""
    # What the API does with a request that lacks that secret
    # (src/api/middleware/edge_only.py). off: nothing. report: answers it and logs it, at
    # most once a minute. enforce: 403. /health and /ready always answer.
    EDGE_ONLY_MODE: Literal["off", "report", "enforce"] = "off"

    # ─── Analytics (Phase 3) ──────────────────────────────────────────────────
    # Day-grouping timezone for the dashboard charts. Postgres groups
    # `date(created_at)` in the session TZ (UTC on Supabase), which would split
    # a Pacific user's day at the wrong boundary. The analytics endpoint groups
    # by created_at AT TIME ZONE this value. Must be a valid IANA zone name.
    ANALYTICS_TIMEZONE: str = "America/Los_Angeles"

    # ─── Worker scaling ──────────────────────────────────────────────────────
    # bcrypt (cost 12, ~0.2 s CPU each) runs off the event loop on this many
    # threads per kind (signup, login) per API process. Size to the replica's CPUs.
    PASSWORD_HASH_WORKERS: int = 1
    # Signups / logins (and every other password check) admitted at once per process; the
    # next gets a fast 503 +
    # Retry-After. Worst wait ~ slots x 0.2 s / PASSWORD_HASH_WORKERS.
    SIGNUP_HASH_SLOTS: int = 10
    LOGIN_HASH_SLOTS: int = 10
    WORKER_CONCURRENCY: int = 2
    # API processes across ALL API replicas (replicas x uvicorn processes each; start.sh
    # runs one per replica). While Redis is down, each process enforces this share of the
    # per-account ceilings (rate_limit _SHARED_FALLBACK_ZONES), so together they allow about
    # the ceiling. shortcut: set by hand, so it must follow every API scale change.
    API_PROCESS_COUNT: int = 2
    # API database connections per process (D4). 0 = unbounded (one per session,
    # the old behaviour). N: replicas x 2 (deploy overlap) x (N + 1 for /ready) must fit the
    # Supavisor session pool size (dashboard), with headroom. Past N a request
    # waits API_DB_CONNECT_WAIT_S for one, then gets a 503.
    API_DB_CONNECTIONS_PER_PROCESS: int = 0
    API_DB_CONNECT_WAIT_S: float = 5.0
    # Max wait per database lock acquisition by an API statement, in ms. Past it the
    # statement fails (55P03) and the request answers 503 + Retry-After, so a locked
    # table cannot hold a pool slot or a connection indefinitely. 0 = leave the
    # connection's own lock_timeout unchanged (the old behaviour). Must be below
    # API_DB_CONNECT_WAIT_S (in ms). It applies to each lock separately, so it bounds
    # neither a statement's total time nor how long a request holds its pool slot.
    API_DB_LOCK_TIMEOUT_MS: int = 2000
    # Scrape slots across ALL worker services (replicas x WORKER_CONCURRENCY). One
    # account runs at most half of them; the rest of its jobs wait (owner, 2026-12-12).
    # 0 = no cap (default): turn it on only once every worker runs this code, and
    # set it to the deployed capacity. shortcut: set by hand, so it must follow every
    # worker scale change.
    SCRAPE_SLOTS_TOTAL: int = 0
    # start.sh reads WORKER_QUEUES from the environment; this mirrors its default.
    WORKER_QUEUES: str = "celery,scrape-priority,scrape,enrichment"

    # ─── Playwright ───────────────────────────────────────────────────────────
    PLAYWRIGHT_HEADLESS: bool = True
    # Route every browser connection through the in-worker SOCKS5 egress proxy
    # (src/scrapers/egress_proxy.py, audit #5 D5-03): one DNS answer per connection,
    # checked, then dialled, and ports limited to 80/443/8080/8443. OFF by default
    # so turning it on is a deliberate, verified step per environment.
    SCRAPER_EGRESS_PROXY_ENABLED: bool = False

    # Which identity the browser presents to portals. See
    # src/scrapers/browser_identity.py for why this is flagged rather than
    # simply corrected: changing the UA can change how a portal responds
    # (content negotiation, bot rules, redirects, cookie gates), and scraper
    # navigation has no unit coverage. Default reproduces the previous
    # hardcoded string byte-for-byte, so shipping this is a no-op.
    #   legacy          — previous hardcoded Windows/Chrome-120 string
    #   linux_dynamic   — real Chromium major + Linux (coherent with the
    #                     container and navigator.platform; the intended target)
    #   windows_dynamic — real major but keeps the Windows claim; for canary
    #                     comparison only
    # Literal, not str: a typo like "linux-dynamic" would otherwise fall through
    # to the legacy UA at the call site and silently turn a canary into a no-op,
    # invalidating the rollout data. pydantic-settings rejects it at boot instead.
    SCRAPER_BROWSER_UA_MODE: Literal["legacy", "linux_dynamic", "windows_dynamic"] = "legacy"
    # Operator escape hatch — wins over the mode. Empty = unused.
    SCRAPER_BROWSER_UA_OVERRIDE: str = ""

    # ─── Scraping ─────────────────────────────────────────────────────────────
    DEFAULT_TIMEOUT: int = 30
    MAX_RETRIES: int = 3
    POLITE_DELAY_MS: int = 300
    # Hard ceiling for a single server-side file download (safe_download_to_file).
    # Bounds memory/disk/network DoS from an oversized or hostile response — the
    # worker runs ~512 MB alongside Chromium, and several jobs can stream at once.
    # Default 100 MB: ~2x the largest known county bulk file (Snohomish tax list
    # ~45 MB) with growth headroom. A response exceeding this aborts and raises.
    MAX_DOWNLOAD_BYTES: int = 104857600  # 100 * 1024 * 1024

    # ─── CAPTCHA solving (2Captcha) ───────────────────────────────────────────
    CAPTCHA_API_KEY: str = ""
    CAPTCHA_ENABLED: bool = False

    # ─── Property Data API (Regrid) ───────────────────────────────────────────
    REGRID_API_TOKEN: str = ""
    REGRID_ENABLED: bool = False

    # ─── Free Enrichment (County GIS) ──────────────────────────────────────────
    GIS_ENRICHMENT_ENABLED: bool = True
    # Background sweep that looks up King tax owner names a job deferred
    # (src/workers/owner_recovery.py). Kill switch: False stops it before any
    # eRealProperty request, e.g. while King is rate-limiting us.
    OWNER_RECOVERY_ENABLED: bool = True
    # Snohomish strict qualification (src/api/lead_qualification.py snohomish_v1,
    # tasks/snohomish-wa-seven.md phase 2b): pre-foreclosure, auction and tax leads are
    # delivered and billed only with a verified owner of record, parcel, addresses and
    # event; the rest are held. OFF until the readers (2c) and late release (2d) exist.
    # Turning it off later keeps rows already stamped under the policy.
    SNOHOMISH_STRICT_QUALIFICATION: bool = False
    # King filing rules (src/workers/tasks_helpers/king_filings.py), both billing changes that
    # wait for the owner. ONE_CLAIM: a recorder filing charged as probate is never charged
    # again as a death certificate, nor the other way round. FILING_ID: a later filing on a
    # property already delivered is a new lead, told apart by its filing number.
    KING_DEATH_FILING_ONE_CLAIM: bool = False
    KING_FILING_ID_DEDUP: bool = False
    # Snohomish (same module; owner, 2026-12-30): an auction notice charged as pre-foreclosure
    # is never charged again as a trustee sale, nor the other way round. Read by the worker.
    SNOHOMISH_NOTICE_ONE_CHARGE: bool = False
    # King strict qualification (src/workers/king_owner_evidence.py king_strict_v1): a King
    # probate, death-certificate, foreclosure or tax lead is delivered and billed only with an
    # owner verified for its parcel, a property address and a mailing address; the rest are
    # held. A billing change that waits for the owner.
    # LATE_DELIVERY delivers and bills a held row once it completes. Switched off later, rows
    # already stamped stay under the policy.
    KING_STRICT_QUALIFICATION: bool = False
    # Cowlitz strict qualification (src/workers/cowlitz_owner_evidence.py cowlitz_strict_v1): a
    # lead is delivered and billed only when the Assessor's deed holder is its party and both
    # addresses are known; the rest are held. A billing change that waits for the owner. Read by
    # the worker. Switched off later, rows already stamped stay under the policy.
    COWLITZ_STRICT_QUALIFICATION: bool = False
    KING_STRICT_LATE_DELIVERY_ENABLED: bool = False
    # Benton strict qualification (src/api/lead_qualification.py benton_strict_v1): a Benton
    # lead is delivered and billed only with an official reference, a parcel on the assessor's
    # current roll, an owner, a property address and a mailing address; the rest are held. A
    # billing change that waits for the owner. LATE_DELIVERY delivers and bills a held row once
    # the mailing sweep completes it. Rows already stamped stay under the policy.
    BENTON_STRICT_QUALIFICATION: bool = False
    BENTON_STRICT_LATE_DELIVERY_ENABLED: bool = False
    # Clark strict qualification (src/workers/clark_owner_evidence.py clark_strict_v1): a Clark
    # probate, death-certificate, pre-foreclosure or trustee-sale lead is delivered and billed
    # only with an owner the county's Fact Sheet names for its parcel, a property address and a
    # mailing address; the rest are held. A billing change that waits for the owner. The county
    # owner's name is read only while one of these two is on, and is never stored.
    # LATE_DELIVERY delivers and bills a held row once it completes. Switched off later, rows
    # already stamped stay under the policy.
    CLARK_STRICT_QUALIFICATION: bool = False
    CLARK_STRICT_LATE_DELIVERY_ENABLED: bool = False
    # Reads King's Certificate of Delinquency (kingcounty.gov) to label a tax lead as in
    # foreclosure. OFF until the county permits it: its website terms bar commercial use
    # without written permission.
    KING_TAX_FORECLOSURE_LIST_ENABLED: bool = False
    # Adds Sammamish to King code violations. OFF until the city agrees: its layer states no
    # licence.
    KING_CV_SAMMAMISH_ENABLED: bool = False
    # Comma-separated STATE:county:record_type whose daily scrape may be reused by another
    # run asking the same question (src/workers/shared_scrape.py). Empty = off.
    SHARED_SCRAPE_TYPES: str = ""
    # Background delivery of held code violations that became complete after their run
    # (src/workers/cv_late_delivery.py): each is delivered and billed once, against the
    # quota window it is delivered in. Kill switch: False delivers and bills nothing.
    CV_LATE_DELIVERY_ENABLED: bool = True
    # Same module, other hold: a non-code-violation row a run held for having no address
    # (plan_cap.mark_no_address_rows) is delivered and billed once when a sweep gives it a
    # property or mailing address (owner, 2026-11-15). Kill switch: False delivers and bills none.
    NO_ADDRESS_LATE_DELIVERY_ENABLED: bool = True
    # Same module, third hold: a King tax lead its run held (not_qualified) until its owner
    # is named (owner, 2026-11-30) is delivered and billed once the owner sweep names it.
    # Kill switch for that hold only: a King tax lead held for having no address is
    # governed by NO_ADDRESS_LATE_DELIVERY_ENABLED (and still waits for its owner).
    KING_TAX_LATE_DELIVERY_ENABLED: bool = True
    # Same module, third hold: a Snohomish row snohomish_v1 held is delivered and billed once
    # it qualifies (tasks/snohomish-wa-seven.md, phase 2d). OFF until the owner switches it
    # on. Kill switch: False delivers and bills none.
    SNOHOMISH_LATE_DELIVERY_ENABLED: bool = False
    # Background sweep that fills King property addresses a job could not look up
    # (src/workers/property_recovery.py): condo extract first, then eRealProperty under the
    # shared lease. Kill switch: False stops it before any request.
    PROPERTY_RECOVERY_ENABLED: bool = True
    # Pierce (Tacoma) code-violation OWNER names from the Pierce Assessor-Treasurer
    # portal (ATIP) taxpayer record, one headless page view per parcel
    # (src/scrapers/enrichment/pierce_atip_owner.py). Owner decision 2026-09-14: legal
    # review cleared storing ATIP taxpayer names FOR CODE-VIOLATION OWNER NAMING ONLY
    # (RCW 42.56.070(8)); every other Pierce use stays address-only. OFF by default:
    # False stops the live pass, the background sweep and the repair script before
    # any request.
    PIERCE_CV_OWNER_ENABLED: bool = False

    # May an ATIP-named Tacoma code-violation lead be sent to a PAID skip trace?
    # OFF by default and deliberately separate from PIERCE_CV_OWNER_ENABLED: the legal
    # review cleared NAMING the owner, and buying phone/email data keyed on that name is
    # a further use nobody has cleared. With this off the lead still shows, exports and
    # delivers with its owner name; only the paid lookup is refused.
    PIERCE_CV_OWNER_SKIP_TRACE_ENABLED: bool = False

    # ─── Skip Trace (Tracerfy, Sprint 4) ──────────────────────────────────────
    TRACERFY_API_TOKEN: str = ""
    TRACERFY_API_BASE_URL: str = "https://tracerfy.com"
    # P0-10: page the owner while the Tracerfy credit balance is below this many
    # credits (src/workers/tracerfy_balance.py, checked hourly). 0 = check off.
    TRACERFY_LOW_BALANCE_CREDITS: int = 0
    TRACERFY_WEBHOOK_SECRET: str = ""
    # Kill switch for the deprecated `POST /webhooks/tracerfy/{provided_secret}`
    # route, which carries the secret in the URL path. True keeps it working (no
    # behaviour change on deploy). Set false once Tracerfy posts to
    # `/webhooks/tracerfy` with the X-Tracerfy-Webhook-Secret header: the legacy
    # route then 410s before the secret compare, retiring the path exposure
    # REVERSIBLY, ahead of deleting the route for good.
    TRACERFY_LEGACY_PATH_ENABLED: bool = True
    SKIP_TRACE_ENABLED: bool = False
    # County GIS owner/taxpayer mailing from layers whose license restricts commercial
    # use of lists of individuals (Snohomish, Cowlitz). OFF until counsel clears it;
    # property-address enrichment from those layers is unaffected.
    COUNTY_GIS_RESTRICTED_MAILING_ENABLED: bool = False
    SKIP_TRACE_CACHE_DAYS: int = 90
    # Tracerfy rate limit is 10 POSTs per 5-minute window. We leave headroom
    # by only submitting up to 2 batches per dispatcher tick (Beat runs every
    # 5 min). Each batch can hold thousands of rows, so throughput is fine;
    # the constraint is burst count, not total rows.
    SKIP_TRACE_MAX_BATCHES_PER_TICK: int = 2
    # Seconds between dispatcher ticks (the beat entry). The pause-state publisher
    # reads the SAME value to decide when its heartbeat is stale, so the two can
    # never disagree. 60..599: a plain beat interval restarts in full on every
    # deploy, so 600+ must be a crontab instead (tests/test_beat_schedule.py). Keep
    # SKIP_TRACE_MAX_BATCHES_PER_TICK * (300 / this) within Tracerfy's 10 POSTs per
    # 5 minutes; a 429 only defers the batch to the next tick.
    SKIP_TRACE_DISPATCH_INTERVAL_SECONDS: int = 300
    # Rolling-24h ceilings on Tracerfy spend, in CREDITS (a normal lookup costs 1,
    # an advanced one 2). Every lookup costs real money and the only other ceiling
    # is the prepaid balance returning 402. Enforced inside the dispatcher's claim
    # lock, so they are hard: no pass, batch or overlapping tick can claim past
    # them. Rows over a cap stay queued and flow as the window clears.
    #   SKIP_TRACE_DAILY_CREDIT_CAP          across ALL tenants.
    #   SKIP_TRACE_ACCOUNT_DAILY_CREDIT_CAP  per account.
    # Unset or 0 = disabled. Set each to a comfortable multiple of the busiest
    # legitimate day, not to the average.
    SKIP_TRACE_DAILY_CREDIT_CAP: int | None = None
    SKIP_TRACE_ACCOUNT_DAILY_CREDIT_CAP: int | None = None
    # DEPRECATED (one release): the old global cap. Used only while
    # SKIP_TRACE_DAILY_CREDIT_CAP is unset, and then read AS CREDITS with a
    # warning, so 1000 means 500 advanced lookups a day.
    SKIP_TRACE_DAILY_ROW_CAP: int | None = None
    # Contact lookups a free-trial account may queue over its WHOLE lifetime, in
    # credits (audit #3 S3-03, owner decision 2026-09-27: a small allowance). A
    # trial has no subscription to bill, so every lookup it buys is paid by us.
    # Unlike the caps above, 0 is not "off": it means a trial gets no lookups.
    SKIP_TRACE_TRIAL_CREDIT_ALLOWANCE: int = 25

    @field_validator(
        "SKIP_TRACE_DAILY_CREDIT_CAP", "SKIP_TRACE_ACCOUNT_DAILY_CREDIT_CAP",
        "SKIP_TRACE_DAILY_ROW_CAP", "SKIP_TRACE_TRIAL_CREDIT_ALLOWANCE",
    )
    @classmethod
    def spend_caps_are_not_negative(cls, v: int | None) -> int | None:
        """A negative cap would be read by nothing sensible; refuse it at boot."""
        if v is not None and v < 0:
            raise ValueError("skip-trace spend caps and allowances must not be negative")
        return v

    @model_validator(mode="after")
    def _public_api_names_its_accounts(self) -> "Settings":
        if self.PUBLIC_API_ENABLED and self.PUBLIC_API_ALLOWED_ACCOUNTS.strip() != "*":
            try:
                listed = [str(uuid.UUID(a.strip())) for a in self.PUBLIC_API_ALLOWED_ACCOUNTS.split(",")]
            except ValueError:
                raise ValueError("PUBLIC_API_ALLOWED_ACCOUNTS must be '*' or comma-separated user ids "
                                 "while PUBLIC_API_ENABLED is true") from None
            # As users.id reads, however it was typed: the check compares text.
            object.__setattr__(self, "PUBLIC_API_ALLOWED_ACCOUNTS", ",".join(listed))
        return self

    @model_validator(mode="after")
    def _edge_enforcement_needs_a_secret(self) -> "Settings":
        # Without one, every request would be refused: fail the deploy, not the customers.
        if self.EDGE_ONLY_MODE == "enforce" and not any(
            len(s.strip()) >= 32 for s in self.EDGE_SHARED_SECRET.split(",")
        ):
            raise ValueError("EDGE_ONLY_MODE=enforce needs EDGE_SHARED_SECRET (32+ characters)")
        return self

    @model_validator(mode="after")
    def _entitlement_enforcement_fails_closed_in_production(self) -> "Settings":
        if (
            self.ENVIRONMENT.strip().lower() == "production"
            and "ENTITLEMENT_ENFORCEMENT" not in self.model_fields_set
        ):
            # object.__setattr__: no recursion even if validate_assignment is ever on.
            object.__setattr__(self, "ENTITLEMENT_ENFORCEMENT", True)
        return self

    @field_validator("PRIVACY_ENFORCEMENT_VERSION")
    @classmethod
    def privacy_enforcement_version_is_not_negative(cls, v: int) -> int:
        if v < 0:
            raise ValueError("PRIVACY_ENFORCEMENT_VERSION must be 0 (off) or more")
        return v

    @field_validator("TRACERFY_LOW_BALANCE_CREDITS")
    @classmethod
    def low_balance_threshold_is_not_negative(cls, v: int) -> int:
        if v < 0:
            raise ValueError("TRACERFY_LOW_BALANCE_CREDITS must be 0 (off) or more")
        return v

    @field_validator("REDIS_URL")
    @classmethod
    def redis_url_sets_no_socket_timeout(cls, v: str) -> str:
        """redis-py and Celery's result backend let URL query options override the
        keyword timeouts, which would bypass REDIS_REQUEST_TIMEOUT_S (and its bound)."""
        from urllib.parse import parse_qs, urlsplit
        given = {k.lower() for k in parse_qs(urlsplit(v).query)}
        if given & {"socket_timeout", "socket_connect_timeout"}:
            raise ValueError(
                "REDIS_URL must not set socket_timeout or socket_connect_timeout; use "
                "REDIS_REQUEST_TIMEOUT_S and BROKER_SOCKET_TIMEOUT_S"
            )
        return v

    @field_validator("REDIS_REQUEST_TIMEOUT_S")
    @classmethod
    def request_redis_timeout_outlasts_the_lock_deadlines(cls, v: float) -> float:
        """At or under the 2 s row-lock deadlines, a socket timeout can fire first and be
        swallowed as a Redis error inside a locked call that must answer 503 instead."""
        if not 2 < v <= 30:
            raise ValueError("REDIS_REQUEST_TIMEOUT_S must be above 2 and at most 30")
        return v

    @field_validator("API_DB_LOCK_TIMEOUT_MS")
    @classmethod
    def api_lock_timeout_fits_the_pool_wait(cls, v: int, info: ValidationInfo) -> int:
        if v < 0:
            raise ValueError("API_DB_LOCK_TIMEOUT_MS must be 0 (off) or positive")
        wait_s = info.data.get("API_DB_CONNECT_WAIT_S")
        if v and wait_s is not None and v >= wait_s * 1000:
            raise ValueError("API_DB_LOCK_TIMEOUT_MS must be below API_DB_CONNECT_WAIT_S")
        return v

    @field_validator("API_PROCESS_COUNT")
    @classmethod
    def api_process_count_is_positive(cls, v: int) -> int:
        """At least one process serves the API; 0 would divide the fallback ceilings by zero."""
        if v < 1:
            raise ValueError("API_PROCESS_COUNT must be at least 1")
        return v

    @field_validator("REDIS_BREAKER_OPEN_S")
    @classmethod
    def redis_breaker_window_is_short(cls, v: float) -> float:
        """Long enough to stop a reconnect storm, short enough that recovery is quick."""
        if not 1 <= v <= 60:
            raise ValueError("REDIS_BREAKER_OPEN_S must be between 1 and 60")
        return v

    @field_validator("BROKER_SOCKET_TIMEOUT_S")
    @classmethod
    def broker_socket_timeout_is_bounded(cls, v: float) -> float:
        if not 1 <= v <= 60:
            raise ValueError("BROKER_SOCKET_TIMEOUT_S must be 1..60")
        return v

    @field_validator("SKIP_TRACE_DISPATCH_INTERVAL_SECONDS")
    @classmethod
    def dispatch_interval_is_a_short_interval(cls, v: int) -> int:
        """Refuse at boot what beat would mis-schedule: 600+ restarts a full period on
        every deploy (a crontab is needed), and under 60 outpaces Tracerfy's limit."""
        if not 60 <= v < 600:
            raise ValueError("SKIP_TRACE_DISPATCH_INTERVAL_SECONDS must be 60..599")
        return v

    @field_validator("TRACERFY_WEBHOOK_SECRET")
    @classmethod
    def webhook_secret_must_be_strong_if_set(cls, v: str) -> str:
        """If a webhook secret is configured, it must be at least 24 chars.
        Empty string is allowed (skip trace disabled)."""
        if v and len(v) < 24:
            raise ValueError(
                "TRACERFY_WEBHOOK_SECRET must be at least 24 characters. "
                "Generate one with: python -c \"import secrets; print(secrets.token_urlsafe(32))\""
            )
        return v

    # ─── Live job log stream (SSE) ────────────────────────────────────────────
    # Concurrent live log streams one user may hold, across all tabs, jobs and
    # API replicas. Each stream holds a Redis Pub/Sub connection for up to 30
    # minutes. Enforced as expiring leases in src/api/sse_leases.py.
    SSE_MAX_STREAMS_PER_USER: int = 5

    @field_validator("SSE_MAX_STREAMS_PER_USER")
    @classmethod
    def sse_cap_must_be_positive(cls, v: int) -> int:
        """0 or less would reject every live stream for every user."""
        if v < 1:
            raise ValueError("SSE_MAX_STREAMS_PER_USER must be at least 1.")
        return v

    # ─── County records retention (weekly purge_old_records) ───────────────
    RECORD_RETENTION_DAYS: int = 365

    # ─── Skip-trace PII retention (Privacy Policy §7) ─────────────────────────
    # Policy §7 promises 365-day deletion of lead records. We keep the lead row
    # (county public-record data) and purge the vendor-sourced contact PII inside
    # it. See tasks/todo-retention-purge.md.
    #
    # SHIPS OFF ON PURPOSE. This deletion is IRREVERSIBLE, and the question of
    # what the 365-day clock runs from is still with counsel: the clock below is
    # `results.skip_trace_attempted_at`, i.e. "retain each newly obtained copy for
    # 365 days" (matching the existing TTL precedent in tasks_helpers/enrich.py),
    # NOT "delete 365 days after the lead was created". Those differ for any row
    # that was re-traced. Rollout is: ENABLED=true + DRY_RUN=true (logs what it
    # WOULD purge, writes nothing) -> read the counts -> DRY_RUN=false.
    # Leaving this off leaves a KNOWN compliance gap; it is tracked as an owner
    # step in tasks/PHASE2-OWNER-RUNBOOK.md, not forgotten here.
    # Account deletion (docs/product/account-deletion-and-export.md). Gates ONLY
    # POST /auth/account/delete: keep it off until the P3 purge beat (which cancels the
    # Stripe subscription, sends the scheduled email and purges) is live, so nobody can
    # open a deletion nothing would finish. Restore is never gated, so turning this off
    # can never strand an account that is already pending.
    ACCOUNT_DELETION_ENABLED: bool = False
    # Account data export (P4): gates every /auth/export route (404 when off). The
    # owner switches it on with the Settings UI (P5).
    ACCOUNT_EXPORT_ENABLED: bool = False
    # One export's ceiling, so a huge account cannot run a
    # worker out of disk or time. Over it the export fails with "contact support".
    ACCOUNT_EXPORT_MAX_ROWS: int = 250_000
    ACCOUNT_EXPORT_MAX_BYTES: int = 200 * 1024 * 1024
    RETENTION_PURGE_ENABLED: bool = False
    RETENTION_PURGE_DRY_RUN: bool = True
    SKIP_TRACE_PII_RETENTION_DAYS: int = 365
    # Cache rows are already unusable past SKIP_TRACE_CACHE_DAYS (the TTL check in
    # enrich.py is read-time only and never deletes), and the cache feeds no
    # billing, metering, delivery or customer-visible audit. Holding raw vendor
    # payloads beyond the reuse window buys nothing, so this tracks the reuse
    # window rather than the 365-day figure.
    SKIP_TRACE_CACHE_RETENTION_DAYS: int = 90
    # Delivered exports in R2 still contain the phone/email, so DB purging alone
    # does not satisfy §7. Belt: an R2 lifecycle rule (owner-configured, and the
    # only thing that reaps an object uploaded by a job that read the PII just
    # before the purge committed). Suspenders: the sweep in the retention task.
    EXPORT_RETENTION_DAYS: int = 365
    # `skip_trace_queues.download_url` is a Tracerfy CDN link to the completion
    # CSV. It is encrypted at rest, but the CDN itself needs NO auth: anyone
    # holding the URL can fetch a file of traced phone numbers. It is kept on
    # purpose, because a batch that was paid for but never applied is recovered by
    # hand from it (tracerfy_ingest.py:350). That recovery only matters while the
    # data is still retainable, so a COMPLETED queue (already ingested, nothing to
    # recover) drops its link after this window, and pending/errored queues keep
    # theirs until the PII retention window itself expires.
    SKIP_TRACE_LINK_RETENTION_DAYS: int = 30
    RETENTION_PURGE_BATCH: int = 1000
    # Days the security log (audit_events: sign-ins, key and webhook changes, ops alerts) is
    # kept; the daily purge_security_log deletes what is older, for good. 0 = off, nothing is
    # ever deleted: the period is the owner's to choose. At least 90, here and in the database (209).
    SECURITY_LOG_RETENTION_DAYS: int = 0

    @field_validator("SECURITY_LOG_RETENTION_DAYS")
    @classmethod
    def security_log_retention_is_off_or_long(cls, v: int) -> int:
        """A typo must not wipe the evidence of last week's break-in."""
        if v != 0 and not 90 <= v <= 3650:
            raise ValueError("SECURITY_LOG_RETENTION_DAYS must be 0 (off) or 90 to 3650.")
        return v

    # ─── Logging ──────────────────────────────────────────────────────────────
    LOG_LEVEL: str = "INFO"

    # ─── Export ───────────────────────────────────────────────────────────────
    EXPORT_FORMAT: str = "csv"

    # ─── M6: operational alerting (watchdog / canary / batch failures) ────────
    # Empty = disabled (dev/CI default). Set to an ops inbox in prod; alerts go
    # out via the existing Resend integration. Cooldown dedupes repeats per
    # (kind, key) so a down portal emails once per window, not once per tick.
    OPS_ALERT_EMAIL: str = ""
    OPS_ALERT_COOLDOWN_SECONDS: int = 21600  # 6h
    # Second, independent route (P0-09): an incident tool's incoming-webhook URL
    # (production: Grafana Cloud IRM). The URL IS the credential, so it is never
    # logged. Empty = webhook route off.
    OPS_ALERT_WEBHOOK_URL: str = ""
    # P0-02: external heartbeat URL (production: the Grafana IRM integration's
    # heartbeat endpoint) pinged every 5 min by the ops_heartbeat beat task, so a dead
    # beat/worker/broker pages from outside. The URL IS the credential (it can fake
    # liveness): never logged. https only. Empty = heartbeat off.
    OPS_HEARTBEAT_URL: str = ""
    # P0-03: Sentry DSN for error tracking (src/utils/error_tracking.py). Empty = the
    # SDK is never initialised. Only sanitised events leave (exception type + stack
    # frames, no message text, request data or task args). Never logged.
    SENTRY_DSN: str = ""

    # ─── Plan limits: records per month (-1 = unlimited) ──────────────────────
    PLAN_LIMITS: ClassVar[dict[str, int]] = {
        "starter": 50,
        "pro": 1000,
        "business": 5000,
        "agency": -1,
    }

    # ─── past_due dunning grace, in days ─────────────────────────────────────
    # How long a subscriber whose payment failed keeps full quota before their
    # account freezes (no new billable work, and the entitlement window stops
    # advancing so an unpaid subscription cannot accrue a fresh bucket every
    # month). Stripe's own retry schedule spans several days, so freezing a
    # customer whose card succeeds on retry 3 would be a self-inflicted outage;
    # serving indefinitely would be free records. 7 days covers the retries.
    # Nothing is ever deleted by the frozen state — data and past exports stay.
    BILLING_PAST_DUE_GRACE_DAYS: int = 7

    def get_allowed_origins(self) -> list[str]:
        # I4: CORS runs with allow_credentials=True, so a wildcard or plaintext
        # origin would let any site (or a MITM on http) make credentialed
        # cross-origin calls. Accept ONLY explicit https:// origins; permit
        # http://localhost / 127.0.0.1 for local dev. A stray "*" or arbitrary
        # http:// entry is dropped rather than silently widening the allowlist.
        out: list[str] = []
        for raw in self.ALLOWED_ORIGINS.split(","):
            origin = raw.strip()
            if not origin or origin == "*":
                continue
            if origin.startswith("https://") or origin.startswith(
                ("http://localhost", "http://127.0.0.1")
            ):
                out.append(origin)
        return out

    def redis_kwargs(self, decode_responses: bool = True) -> dict:
        """Return kwargs for redis.from_url() with correct SSL config.

        SECURITY (M1): for rediss:// we VERIFY the server certificate. The
        broker holds the JWT blacklist + brute-force/rate-limit counters, so a
        MITM on the Redis link could undermine auth — cert verification closes
        that. Upstash presents a publicly-trusted certificate (the billing.py
        rediss:// clients already connect with redis-py's default "required"
        and work in prod), so we pin ssl_cert_reqs="required" and point at
        certifi's CA bundle so validation succeeds regardless of the
        container's system CA store. REDIS_SSL_CERT_REQS is an env-only escape
        hatch (set "none") in case a future broker uses a private cert chain.

        NOTE: redis-py's SSL context builder accepts the STRING
        "none"/"optional"/"required" here — NOT the ssl.CERT_NONE integer
        constant, which crashes at connect with "RedisSSLContext object has no
        attribute cert_reqs" (the L5 prod outage). Keep these as strings.
        """
        kwargs: dict = {"decode_responses": decode_responses}
        if self.REDIS_URL.startswith("rediss://"):
            kwargs["ssl_cert_reqs"] = self.REDIS_SSL_CERT_REQS
            # Only attach a CA bundle when actually verifying.
            if self.REDIS_SSL_CERT_REQS != "none":
                ca = self.REDIS_SSL_CA_CERTS
                if not ca:
                    try:
                        import certifi
                        ca = certifi.where()
                    except Exception:
                        ca = ""
                if ca:
                    kwargs["ssl_ca_certs"] = ca
        return kwargs

    def redis_request_kwargs(self) -> dict:
        """redis_kwargs() plus the request-path socket timeouts. Only for clients that
        run short commands: a blocking read or a long pubsub wait would time out."""
        return {
            **self.redis_kwargs(),
            "socket_timeout": self.REDIS_REQUEST_TIMEOUT_S,
            "socket_connect_timeout": self.REDIS_REQUEST_TIMEOUT_S,
        }

    def ensure_dirs(self) -> None:
        self.EXPORTS_DIR.mkdir(parents=True, exist_ok=True)
        self.LOGS_DIR.mkdir(parents=True, exist_ok=True)


settings = Settings()
