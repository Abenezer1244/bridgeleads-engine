"""Send ONE labelled test alert through the live ops alert routes, and say what happened.

    railway run --service worker python scripts/ops_send_test_alert.py          # report only
    railway run --service worker python scripts/ops_send_test_alert.py --send   # send once

It goes through the same send_ops_alert() as every real alert (e-mail via Resend, and the
incident webhook OPS_ALERT_WEBHOOK_URL), so a delivered test proves the route the real
alerts use. The webhook opens an incident titled "[TEST] ...": resolve it by hand. Its key is
the current UTC time, so no cooldown can suppress it and it never mutes a real alert.

Without --send it only reports which routes are configured. It never prints the webhook
URL (the URL is the credential) or the full alert e-mail address.
"""
import os
import sys
from datetime import UTC, datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _mask(email: str) -> str:
    local, _, domain = email.partition("@")
    return f"{local[:1]}***@{domain}" if domain else "(set, not an address)"


def main() -> int:
    from sqlalchemy import text

    from src.config import settings
    from src.db.session import system_sync_session
    from src.workers.ops_alerts import send_ops_alert

    email_on = bool(settings.OPS_ALERT_EMAIL and settings.RESEND_API_KEY)
    print(f"environment: {settings.ENVIRONMENT}")
    print(f"e-mail route: {'on, to ' + _mask(settings.OPS_ALERT_EMAIL) if email_on else 'OFF'}")
    print(f"webhook route: {'on' if settings.OPS_ALERT_WEBHOOK_URL else 'OFF'}")
    if "--send" not in sys.argv[1:]:
        print("report only: add --send to send one test alert")
        return 0
    if not email_on and not settings.OPS_ALERT_WEBHOOK_URL:
        print("no route configured: nothing to test")
        return 1
    key = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    delivered = send_ops_alert(
        "test", key,
        "[TEST] BridgeLeads ops alert route check (no action needed)",
        "A labelled test of the ops alert routes, sent by scripts/ops_send_test_alert.py "
        f"at {key}. If you received this, the route works. Resolve the incident this "
        "opened in the incident tool by hand.",
    )
    with system_sync_session() as db:
        detail = db.execute(text(
            "SELECT detail FROM audit_events WHERE event = 'ops_alert' AND path = :p "
            "ORDER BY created_at DESC LIMIT 1"), {"p": f"test:{key}"}).scalar_one_or_none()
    print(f"delivered by at least one route: {delivered}")
    print(f"audit row: {detail or 'MISSING'}")
    return 0 if delivered else 1


if __name__ == "__main__":
    raise SystemExit(main())
