"""
Initial Data Vault schema migration.

Creates the foundational Hub, Link, and Satellite tables
for the Data Vault 2.0 warehouse design.

Demonstrates:
  - Hash key generation for Data Vault entities
  - Hub tables with business keys and metadata
  - Link tables connecting multiple hubs
  - Satellite tables with time-variant descriptive data
  - Bulk insertion of reference data (regions, categories)

Revision ID: 001_initial
"""
from alembic import op
import sqlalchemy as sa
from hashlib import md5

# Revision identifiers
revision = "001_initial"
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    """Create initial Data Vault schema with Hubs, Links, and Satellites."""

    # --- Hub: Category ---
    op.execute("""
        CREATE TABLE IF NOT EXISTS h_category (
            hash_key         VARCHAR(32)   NOT NULL PRIMARY KEY,
            load_date        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            record_source    VARCHAR(200),
            category_name    VARCHAR(500)  NOT NULL
        );
    """)

    # --- Hub: Platform ---
    op.execute("""
        CREATE TABLE IF NOT EXISTS h_platform (
            hash_key         VARCHAR(32)   NOT NULL PRIMARY KEY,
            load_date        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            record_source    VARCHAR(200),
            platform_name    VARCHAR(500)  NOT NULL
        );
    """)

    # --- Hub: Creative ---
    op.execute("""
        CREATE TABLE IF NOT EXISTS h_creative (
            hash_key         VARCHAR(32)   NOT NULL PRIMARY KEY,
            load_date        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            record_source    VARCHAR(200),
            creative_name    VARCHAR(1000) NOT NULL
        );
    """)

    # --- Hub: Region ---
    op.execute("""
        CREATE TABLE IF NOT EXISTS h_region (
            hash_key         VARCHAR(32)   NOT NULL PRIMARY KEY,
            load_date        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            record_source    VARCHAR(200),
            region_code      INTEGER       NOT NULL,
            region_name      VARCHAR(500)
        );
    """)

    # --- Link: Platform-Category-Occurrence ---
    op.execute("""
        CREATE TABLE IF NOT EXISTS nhl_platform_category_occurrence (
            hash_key             VARCHAR(32)   NOT NULL PRIMARY KEY,
            load_date            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            h_category_hash_key  VARCHAR(32)   REFERENCES h_category(hash_key),
            h_platform_hash_key  VARCHAR(32)   REFERENCES h_platform(hash_key),
            h_creative_hash_key  VARCHAR(32)   REFERENCES h_creative(hash_key),
            h_region_hash_key    VARCHAR(32)   REFERENCES h_region(hash_key)
        );
    """)

    # --- Satellite: Occurrence Metrics ---
    op.execute("""
        CREATE TABLE IF NOT EXISTS lsat_occurrence (
            hash_key         VARCHAR(32)   NOT NULL,
            load_date        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            week             DATE,
            impressions      NUMBER(18, 6),
            spend            NUMBER(18, 6),
            clicks           NUMBER(18, 0),
            views            NUMBER(18, 0),
            record_source    VARCHAR(200),
            PRIMARY KEY (hash_key, load_date)
        );
    """)

    # --- Satellite: Category Descriptors ---
    op.execute("""
        CREATE TABLE IF NOT EXISTS hsat_category (
            hash_key         VARCHAR(32)   NOT NULL,
            load_date        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            category_code    VARCHAR(20),
            parent_category  VARCHAR(500),
            record_source    VARCHAR(200),
            PRIMARY KEY (hash_key, load_date)
        );
    """)

    # --- Seed reference data: sample regions ---
    regions = [
        (500, "Portland-Auburn"),
        (501, "New York"),
        (502, "Binghamton"),
        (503, "Macon"),
        (504, "Philadelphia"),
    ]
    for code, name in regions:
        hash_key = md5(str(code).encode()).hexdigest()
        op.execute(f"""
            INSERT INTO h_region (hash_key, record_source, region_code, region_name)
            SELECT '{hash_key}', 'migration', {code}, '{name}'
            WHERE NOT EXISTS (
                SELECT 1 FROM h_region WHERE hash_key = '{hash_key}'
            );
        """)


def downgrade():
    """Drop all Data Vault tables."""
    tables = [
        "lsat_occurrence",
        "hsat_category",
        "nhl_platform_category_occurrence",
        "h_region",
        "h_creative",
        "h_platform",
        "h_category",
    ]
    for table in tables:
        op.execute(f"DROP TABLE IF EXISTS {table} CASCADE;")
