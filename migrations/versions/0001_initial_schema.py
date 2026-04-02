"""
migrations/versions/0001_initial_schema.py
───────────────────────────────────────────
Initial database schema.
Creates all tables defined in pipeline/models.py.

Covers:
  - retailers
  - raw_scrape_log          (FR-005, BR-005)
  - normalized_prices       (FR-004, FR-020, FR-021, FR-024)
  - price_history           (FR-022)
  - price_conflict_log      (FR-023)
  - flyer_sources           (FR-010)
  - processed_flyers        (FR-016)
  - flyer_raw_items         (FR-013)
  - flyer_review_queue      (FR-014)
  - job_execution_log       (FR-031)
"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ── retailers ─────────────────────────────────────────────────────────
    op.create_table(
        "retailers",
        sa.Column("retailer_id",  sa.String(32),  primary_key=True),
        sa.Column("display_name", sa.String(128), nullable=False),
        sa.Column("base_url",     sa.String(512), nullable=False),
        sa.Column("language",     sa.String(8),   nullable=False, server_default="fr-CA"),
        sa.Column("enabled",      sa.Boolean(),   nullable=False, server_default="true"),
        sa.Column("created_at",   sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at",   sa.DateTime(timezone=True), server_default=sa.func.now()),
    )

    # ── raw_scrape_log (FR-005) ────────────────────────────────────────────
    op.create_table(
        "raw_scrape_log",
        sa.Column("id",          sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("retailer_id", sa.String(32),   nullable=False),
        sa.Column("run_id",      postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("scraped_at",  sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("http_status", sa.Integer(),    nullable=True),
        sa.Column("product_url", sa.String(2048), nullable=True),
        sa.Column("raw_payload", postgresql.JSONB(), nullable=False),
        sa.Column("error_code",  sa.String(64),   nullable=True),
    )
    op.create_index("ix_raw_scrape_retailer_date", "raw_scrape_log", ["retailer_id", "scraped_at"])
    op.create_index("ix_raw_scrape_run_id",        "raw_scrape_log", ["run_id"])

    # ── normalized_prices (FR-004, FR-020, FR-021, FR-024) ────────────────
    op.create_table(
        "normalized_prices",
        sa.Column("id",              sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("retailer_id",     sa.String(32),   sa.ForeignKey("retailers.retailer_id"), nullable=False),
        sa.Column("sku",             sa.String(128),  nullable=False),
        sa.Column("store_region",    sa.String(64),   nullable=True),
        sa.Column("product_name",    sa.String(512),  nullable=False),
        sa.Column("product_name_fr", sa.String(512),  nullable=True),
        sa.Column("brand",           sa.String(256),  nullable=True),
        sa.Column("unit_size",       sa.Float(),      nullable=True),
        sa.Column("unit_of_measure", sa.String(32),   nullable=True),
        sa.Column("category_raw",    sa.String(256),  nullable=True),
        sa.Column("current_price",   sa.Numeric(10, 2), nullable=False),
        sa.Column("regular_price",   sa.Numeric(10, 2), nullable=True),
        sa.Column("price_per_100g",  sa.Numeric(10, 4), nullable=True),
        sa.Column("is_promotional",  sa.Boolean(),    nullable=False, server_default="false"),
        sa.Column("promo_end_date",  sa.Date(),       nullable=True),
        sa.Column("source",          sa.String(16),   nullable=False, server_default="web"),
        sa.Column("is_stale",        sa.Boolean(),    nullable=False, server_default="false"),
        sa.Column("scraped_at",      sa.DateTime(timezone=True), nullable=False),
        sa.Column("normalized_at",   sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at",      sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.UniqueConstraint("retailer_id", "sku", name="uq_retailer_sku"),
    )
    for idx_name, cols in [
        ("ix_np_retailer_id",  ["retailer_id"]),
        ("ix_np_product_name", ["product_name"]),
        ("ix_np_is_stale",     ["is_stale"]),
        ("ix_np_is_promo",     ["is_promotional"]),
        ("ix_np_scraped_at",   ["scraped_at"]),
    ]:
        op.create_index(idx_name, "normalized_prices", cols)

    # Full-text search index for French/English product names
    op.execute("""
        CREATE INDEX ix_np_product_fts ON normalized_prices
        USING gin(to_tsvector('french', product_name));
    """)

    # ── price_history (FR-022) ─────────────────────────────────────────────
    op.create_table(
        "price_history",
        sa.Column("id",             sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("retailer_id",    sa.String(32),   nullable=False),
        sa.Column("sku",            sa.String(128),  nullable=False),
        sa.Column("price_date",     sa.Date(),       nullable=False),
        sa.Column("current_price",  sa.Numeric(10, 2), nullable=False),
        sa.Column("regular_price",  sa.Numeric(10, 2), nullable=True),
        sa.Column("is_promotional", sa.Boolean(),    nullable=False, server_default="false"),
        sa.Column("source",         sa.String(16),   nullable=False, server_default="web"),
        sa.Column("is_archived",    sa.Boolean(),    nullable=False, server_default="false"),
        sa.Column("created_at",     sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.UniqueConstraint("retailer_id", "sku", "price_date", name="uq_history_retailer_sku_date"),
    )
    op.create_index("ix_ph_retailer_date", "price_history", ["retailer_id", "price_date"])
    op.create_index("ix_ph_archived",      "price_history", ["is_archived"])

    # ── price_conflict_log (FR-023) ────────────────────────────────────────
    op.create_table(
        "price_conflict_log",
        sa.Column("id",                    sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("retailer_id",           sa.String(32),   nullable=False),
        sa.Column("sku",                   sa.String(128),  nullable=False),
        sa.Column("conflict_date",         sa.Date(),       nullable=False),
        sa.Column("superseded_price",      sa.Numeric(10, 2), nullable=False),
        sa.Column("superseded_scraped_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("winning_price",         sa.Numeric(10, 2), nullable=False),
        sa.Column("winning_scraped_at",    sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at",            sa.DateTime(timezone=True), server_default=sa.func.now()),
    )

    # ── flyer_sources (FR-010) ─────────────────────────────────────────────
    op.create_table(
        "flyer_sources",
        sa.Column("id",          sa.Integer(),    primary_key=True, autoincrement=True),
        sa.Column("retailer_id", sa.String(32),   nullable=False),
        sa.Column("source_url",  sa.String(2048), nullable=False),
        sa.Column("format",      sa.String(32),   nullable=False, server_default="pdf"),
        sa.Column("language",    sa.String(8),    nullable=False, server_default="fr-CA"),
        sa.Column("enabled",     sa.Boolean(),    nullable=False, server_default="true"),
        sa.Column("created_at",  sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_flyer_sources_retailer", "flyer_sources", ["retailer_id"])

    # ── processed_flyers (FR-016) ──────────────────────────────────────────
    op.create_table(
        "processed_flyers",
        sa.Column("id",              sa.Integer(),   primary_key=True, autoincrement=True),
        sa.Column("retailer_id",     sa.String(32),  nullable=False),
        sa.Column("file_hash",       sa.String(64),  nullable=False, unique=True),
        sa.Column("source_url",      sa.String(2048), nullable=True),
        sa.Column("week_start",      sa.Date(),      nullable=True),
        sa.Column("page_count",      sa.Integer(),   nullable=True),
        sa.Column("processed_at",    sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("items_extracted", sa.Integer(),   nullable=True),
        sa.Column("items_published", sa.Integer(),   nullable=True),
        sa.Column("items_queued",    sa.Integer(),   nullable=True),
    )
    op.create_index("ix_processed_flyers_retailer", "processed_flyers", ["retailer_id"])

    # ── flyer_raw_items (FR-013) ───────────────────────────────────────────
    op.create_table(
        "flyer_raw_items",
        sa.Column("id",                    sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("retailer_id",           sa.String(32),   nullable=False),
        sa.Column("flyer_hash",            sa.String(64),   nullable=False),
        sa.Column("product_name_raw",      sa.Text(),       nullable=True),
        sa.Column("promotional_price",     sa.Numeric(10, 2), nullable=True),
        sa.Column("regular_price",         sa.Numeric(10, 2), nullable=True),
        sa.Column("promo_start_date",      sa.Date(),       nullable=True),
        sa.Column("promo_end_date",        sa.Date(),       nullable=True),
        sa.Column("participating_regions", sa.Text(),       nullable=True),
        sa.Column("ocr_confidence",        sa.Float(),      nullable=False),
        sa.Column("page_number",           sa.Integer(),    nullable=True),
        sa.Column("raw_ocr_response",      postgresql.JSONB(), nullable=True),
        sa.Column("extracted_at",          sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_fri_retailer",   "flyer_raw_items", ["retailer_id"])
    op.create_index("ix_fri_flyer_hash", "flyer_raw_items", ["flyer_hash"])

    # ── flyer_review_queue (FR-014) ────────────────────────────────────────
    op.create_table(
        "flyer_review_queue",
        sa.Column("id",                sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("raw_item_id",       sa.BigInteger(), sa.ForeignKey("flyer_raw_items.id"), nullable=False),
        sa.Column("retailer_id",       sa.String(32),   nullable=False),
        sa.Column("product_name_raw",  sa.Text(),       nullable=True),
        sa.Column("promotional_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("ocr_confidence",    sa.Float(),      nullable=False),
        sa.Column("status",            sa.String(32),   nullable=False, server_default="PENDING_REVIEW"),
        sa.Column("reviewer_notes",    sa.Text(),       nullable=True),
        sa.Column("reviewed_at",       sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at",        sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_frq_status",   "flyer_review_queue", ["status"])
    op.create_index("ix_frq_retailer", "flyer_review_queue", ["retailer_id"])

    # ── job_execution_log (FR-031) ─────────────────────────────────────────
    op.create_table(
        "job_execution_log",
        sa.Column("id",                sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("task_id",           sa.String(255),  nullable=False),
        sa.Column("task_name",         sa.String(255),  nullable=False),
        sa.Column("retailer_id",       sa.String(32),   nullable=True),
        sa.Column("run_date",          sa.Date(),       nullable=False),
        sa.Column("started_at",        sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at",      sa.DateTime(timezone=True), nullable=True),
        sa.Column("status",            sa.String(32),   nullable=False),
        sa.Column("records_processed", sa.Integer(),    nullable=True),
        sa.Column("error_message",     sa.Text(),       nullable=True),
        sa.Column("retry_count",       sa.Integer(),    nullable=False, server_default="0"),
        sa.Column("failure_scope",     sa.String(32),   nullable=True),
        sa.Column("created_at",        sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_jel_task_id",  "job_execution_log", ["task_id"])
    op.create_index("ix_jel_run_date", "job_execution_log", ["run_date"])
    op.create_index("ix_jel_status",   "job_execution_log", ["status"])

    # ── Seed: retailer master data ─────────────────────────────────────────
    op.execute("""
        INSERT INTO retailers (retailer_id, display_name, base_url, language, enabled)
        VALUES
            ('iga',     'IGA',      'https://www.iga.net',      'fr-CA', true),
            ('metro',   'Metro',    'https://www.metro.ca',     'fr-CA', true),
            ('maxi',    'Maxi',     'https://www.maxi.ca',      'fr-CA', true),
            ('provigo', 'Provigo',  'https://www.provigo.ca',   'fr-CA', true),
            ('superc',  'Super C',  'https://www.superc.ca',    'fr-CA', true);
    """)


def downgrade() -> None:
    tables = [
        "job_execution_log",
        "flyer_review_queue",
        "flyer_raw_items",
        "processed_flyers",
        "flyer_sources",
        "price_conflict_log",
        "price_history",
        "normalized_prices",
        "raw_scrape_log",
        "retailers",
    ]
    for table in tables:
        op.drop_table(table)
