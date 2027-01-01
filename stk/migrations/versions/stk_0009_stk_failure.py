"""stk failures: logged exceptions, grouped, while STK_OBSERVE is on."""

import sqlalchemy as sa
from alembic import op

revision = "stk_0009"
down_revision = "stk_0008"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "stk_failure",
        sa.Column("id", sa.String(length=16), nullable=False),
        sa.Column("kind", sa.String(length=16), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("error", sa.String(length=255), nullable=False),
        sa.Column("location", sa.String(length=255), nullable=False),
        sa.Column("trace", sa.Text(), nullable=False),
        sa.Column("release", sa.String(length=64), nullable=False),
        sa.Column("count", sa.Integer(), nullable=False),
        sa.Column("first_seen", sa.DateTime(), nullable=False),
        sa.Column("last_seen", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_stk_failure")),
    )


def downgrade() -> None:
    op.drop_table("stk_failure")
