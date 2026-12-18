"""users.credential_generation: revocation by version, not by clock.

Every "sign out everywhere" event (password reset or change, logout-all, MFA
enable/disable, break-glass, email change, account deletion) increments it in the
same transaction as the change it protects. Every token carries the value it was
granted from (claim `cg`); a token whose `cg` differs from the row is dead. This
closes the races the revoked_at timestamp could not (a login or refresh minting
a token stamped after the cutoff, and clock skew between API replicas). Tokens
issued before this column existed carry no `cg` and count as 0.

Adding a NOT NULL column with a constant default is a metadata-only change on
Postgres 11+ (no table rewrite), but it still needs a brief ACCESS EXCLUSIVE lock:
lock_timeout makes the boot migration fail fast (and retry) rather than queue
every request behind a long transaction on users.

Forward-only. Dropping the column would hand validation back to the timestamp
check alone and could revive a token refused only by its generation.

Revision ID: 183
Revises: 182
Create Date: 2026-12-10
"""

import sqlalchemy as sa
from alembic import op

revision = "183"
down_revision = "182"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
    op.add_column(
        "users",
        sa.Column("credential_generation", sa.BigInteger(), nullable=False, server_default=sa.text("0")),
    )


def downgrade() -> None:
    raise RuntimeError(
        "183 is forward-only: dropping users.credential_generation could revive tokens "
        "refused only by their generation. Roll back by re-deploying code, not schema."
    )
