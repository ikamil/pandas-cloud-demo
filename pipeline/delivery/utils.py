"""
Delivery layer utilities.

Provides SQL template reading and schema naming helpers.
"""
import os


def read_sql(filename: str, **kwargs) -> str:
    """Read a SQL template file and interpolate keyword arguments."""
    sql_dir = os.path.join(os.path.dirname(__file__), "sql")
    with open(os.path.join(sql_dir, filename)) as f:
        template = f.read()
    return template.format(**kwargs)


def get_delivery_schema(version: str) -> str:
    """Convert a version string like '2024/Q1/V1' into a schema name.

    Example: '2024/Q1/V1' -> 'DELIVERY_2024_Q1_V1'
    """
    return "DELIVERY_" + version.replace("/", "_")
