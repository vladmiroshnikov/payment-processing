"""Track notification retries independently after terminal processing failures."""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "payments",
        sa.Column("notification_attempts", sa.Integer(), nullable=False, server_default="0"),
    )


def downgrade():
    op.drop_column("payments", "notification_attempts")
