"""Which way a narrative leans, as the weekly read judged it, and the
sources the narratives table has read since it was first described.

Revision ID: d6f8a0c2e4b6
Revises: c4e6a8b0d2f4
"""
import sqlalchemy as sa
from alembic import op


revision = 'd6f8a0c2e4b6'
down_revision = 'c4e6a8b0d2f4'
branch_labels = None
depends_on = None

TABLE = 'title_narrative'
FOUR_SOURCES = ("Narratives named over one week's sampled reviews, "
                'press, developer posts and trailer comments per title. '
                'Names are model-authored; counts, shares and status '
                'are arithmetic. Never scored.')
EVERY_SOURCE = ("Narratives named over one week's sampled reviews, "
                'press, developer posts, trailer comments, Reddit and '
                'Bluesky posts and news headlines per title. Names and '
                'lean are model-authored; counts, shares and status are '
                'arithmetic. Never scored.')
FOUR_MIX = '{review|press|news|youtube: items}.'
EVERY_MIX = '{review|press|news|youtube|reddit|bluesky|gdelt: items}.'


def upgrade():
    """One nullable column, so a worker still on the old code keeps
    writing through a deploy; a week read before it stays NULL."""
    op.add_column(
        TABLE,
        sa.Column('lean', sa.Text(),
                  comment="'positive' | 'negative' | 'mixed' as the "
                          'weekly read judged the narrative; NULL for '
                          'a week read before the stamp.'),
        schema='games')
    op.create_table_comment(TABLE, EVERY_SOURCE,
                            existing_comment=FOUR_SOURCES, schema='games')
    op.alter_column(TABLE, 'source_mix', comment=EVERY_MIX,
                    existing_comment=FOUR_MIX, schema='games')


def downgrade():
    """Drop only what this revision added."""
    op.alter_column(TABLE, 'source_mix', comment=FOUR_MIX,
                    existing_comment=EVERY_MIX, schema='games')
    op.create_table_comment(TABLE, FOUR_SOURCES,
                            existing_comment=EVERY_SOURCE, schema='games')
    op.drop_column(TABLE, 'lean', schema='games')
