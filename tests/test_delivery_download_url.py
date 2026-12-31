"""Tests for the delivery download-URL builder (`_delivery_download_url`).

The builder only ever mints a revocable app download-token link bound to the
owner's credential generation. With API_BASE_URL unset it raises in EVERY
environment: the raw storage presign it once fell back to cannot be revoked by a
sign-out-everywhere (and 401s in production).

No mocks: we drive the real builder with real settings (toggled via the
`settings` singleton).
"""

import uuid

import pytest

from src.config import settings
from src.workers.tasks_helpers.status import _delivery_download_url


@pytest.fixture
def restore_settings():
    """Snapshot + restore the two settings this builder reads."""
    saved = (settings.API_BASE_URL, settings.ENVIRONMENT)
    yield
    settings.API_BASE_URL, settings.ENVIRONMENT = saved


def test_mints_app_token_link_when_api_base_url_set(restore_settings):
    import jwt

    settings.API_BASE_URL = "https://api.bridgeleads.io/"  # trailing slash on purpose
    job_id = uuid.uuid4().hex

    url = _delivery_download_url(job_id, uuid.uuid4(), 7)

    # rstrip('/') applied, app download route, token present.
    assert url.startswith(f"https://api.bridgeleads.io/jobs/{job_id}/download?token=")
    # Bound to the generation the caller read with the destination.
    claims = jwt.decode(url.split("token=", 1)[1], options={"verify_signature": False})
    assert claims["cg"] == 7


@pytest.mark.parametrize("env_value", ["production", " Production ", "development", "test"])
def test_raises_in_every_environment_when_api_base_url_blank(restore_settings, env_value):
    settings.API_BASE_URL = ""
    settings.ENVIRONMENT = env_value
    with pytest.raises(RuntimeError, match="API_BASE_URL is required"):
        _delivery_download_url(uuid.uuid4().hex, uuid.uuid4(), 0)


class TestDeliverySummaryMessage:
    def test_summary_message_rendered_in_both_bodies(self):
        from src.workers.delivery import _build_lead_delivery_email

        subject, html_body, text_body = _build_lead_delivery_email(
            "My Batch", 0, "https://app.bridgeleads.io/batches/abc", "csv",
            summary_message="0 cross-list overlap leads found across 12 scraped leads.",
            link_expires=False,
        )
        assert "0 cross-list overlap leads" in html_body
        assert "0 cross-list overlap leads" in text_body

    def test_batch_link_has_no_expiry_copy(self):
        from src.workers.delivery import _build_lead_delivery_email

        _, html_body, text_body = _build_lead_delivery_email(
            "My Batch", 5, "https://app.bridgeleads.io/batches/abc", "csv",
            link_expires=False,
        )
        # The in-app batch page never expires — the 48h line is presign-only copy.
        assert "expires in 48 hours" not in html_body
        assert "expires in 48 hours" not in text_body

    def test_default_keeps_expiry_and_no_summary(self):
        from src.workers.delivery import _build_lead_delivery_email

        _, html_body, text_body = _build_lead_delivery_email(
            "Scraper", 5, "https://x/dl", "csv",
        )
        assert "expires in 48 hours" in html_body
        assert "expires in 48 hours" in text_body


@pytest.mark.asyncio
async def test_delivery_reads_destinations_and_generation_as_they_stand_now(
    db, starter_user, scraper_config,
):
    """One read, current values: a destination removed and a sign-out-everywhere after
    export are both seen, and an owner being deleted gets no delivery at all."""
    from sqlalchemy import text

    from src.db.session import rls_sync_session
    from src.workers.tasks_helpers.status import delivery_snapshot

    await db.execute(text(
        "UPDATE scraper_configs SET deliver = CAST(:d AS json) WHERE id = :c"),
        {"d": '{"emails": []}', "c": scraper_config.id})
    await db.execute(text(
        "UPDATE users SET credential_generation = credential_generation + 1, plan = 'business' "
        "WHERE id = :u"), {"u": starter_user.id})
    await db.commit()
    with rls_sync_session(str(starter_user.id)) as s:
        deliver, cg, plan = delivery_snapshot(s, scraper_config.id, scraper_config.user_id)
    assert deliver.get("emails") == []
    assert cg == starter_user.credential_generation + 1
    assert plan == "business"

    await db.execute(text("UPDATE users SET is_active = false WHERE id = :u"),
                     {"u": starter_user.id})
    await db.commit()
    with rls_sync_session(str(starter_user.id)) as s:
        assert delivery_snapshot(s, scraper_config.id, scraper_config.user_id) == ({}, 0, "starter")
