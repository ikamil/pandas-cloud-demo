"""
Extended Snowflake hook with bulk insert capabilities.

Adds batch INSERT support to the standard Airflow SnowflakeHook,
useful for programmatic data loading when COPY INTO is not suitable
(e.g., small datasets, complex transformations, upserts).
"""
from airflow.contrib.hooks.snowflake_hook import SnowflakeHook


class SnowflakeBulkHook(SnowflakeHook):
    """SnowflakeHook extension with bulk insert method.

    Supports:
      - Chunked batch insertions (configurable batch size)
      - Transaction management (commit per batch or all-at-once)
      - Parameterized INSERT for SQL injection safety
    """

    def bulk_insert(self, table, rows, columns=None, chunk_size=10000, commit_every=0):
        """Insert rows into a Snowflake table in batches.

        Args:
            table: Target table name (schema.table)
            rows: List of tuples, each tuple is one row
            columns: Optional list of column names
            chunk_size: Number of rows per INSERT statement
            commit_every: Commit after this many rows (0 = commit at end)
        """
        conn = self.get_conn()
        cursor = conn.cursor()

        col_clause = ""
        if columns:
            col_clause = "(" + ", ".join(columns) + ")"

        placeholders = ", ".join(["%s"] * len(rows[0]))

        total = 0
        for i in range(0, len(rows), chunk_size):
            chunk = rows[i : i + chunk_size]
            sql = f"INSERT INTO {table} {col_clause} VALUES ({placeholders})"
            cursor.executemany(sql, chunk)
            total += len(chunk)

            if commit_every and total >= commit_every:
                conn.commit()
                total = 0
                self.log.info(f"Committed {i + len(chunk)} rows")

        conn.commit()
        cursor.close()
        self.log.info(f"Bulk insert complete: {len(rows)} rows into {table}")
