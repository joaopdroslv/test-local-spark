"""The simulated ERP database (TODO 4.4): its schema and how to create it.

The ERP owns its schema (primary keys, foreign keys, types), like a real application does:
the tables are created here with plain SQL, and Spark only appends rows to them
(jobs/build_erp.py). Two reasons besides realism:
- Spark 4's JDBC writer checks whether a table exists by querying it, and only accepts the
  failure as "not found" if the driver reports a standard SQLSTATE. sqlite-jdbc doesn't, so
  letting Spark create the tables (mode "overwrite" / "errorifexists") raises instead.
- Spark would create its own column types; here they are chosen. SQLite's own gotchas:
  `INTEGER` comes back to Spark as a 32-bit int (category ids need BIGINT), and NUMERIC is
  stored as a float but reported with its declared precision, so Spark reads decimal(10,2).
"""

import sqlite3
from pathlib import Path

# In foreign key order: a table comes after the tables it references
TABLES = ("categories", "suppliers", "products", "shipping_rates")

# For Spark's jdbc reader / writer: the driver class of sqlite-jdbc (baked into the image)
JDBC_PROPERTIES = {"driver": "org.sqlite.JDBC"}


def jdbc_url(path: str) -> str:
    """`jdbc_url("data/source/erp/erp.db")` -> "jdbc:sqlite:data/source/erp/erp.db"."""
    return f"jdbc:sqlite:{path}"


SCHEMA_SQL = """
CREATE TABLE categories (
    category_id      BIGINT PRIMARY KEY,
    category_code    TEXT,
    department       TEXT NOT NULL,
    margin_min       REAL NOT NULL,
    margin_max       REAL NOT NULL,
    weight_min_kg    REAL NOT NULL,
    weight_max_kg    REAL NOT NULL,
    density_kg_per_l REAL NOT NULL
);

CREATE TABLE suppliers (
    supplier_id INTEGER PRIMARY KEY,
    name        TEXT NOT NULL UNIQUE,
    country     TEXT NOT NULL
);

CREATE TABLE products (
    product_id  BIGINT PRIMARY KEY,
    category_id BIGINT NOT NULL REFERENCES categories (category_id),
    brand       TEXT,
    supplier_id INTEGER NOT NULL REFERENCES suppliers (supplier_id),
    unit_cost   NUMERIC(10, 2) NOT NULL,
    weight_kg   REAL NOT NULL,
    length_cm   REAL NOT NULL,
    width_cm    REAL NOT NULL,
    height_cm   REAL NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE shipping_rates (
    min_kg REAL PRIMARY KEY,
    max_kg REAL NOT NULL,
    cost   NUMERIC(10, 2) NOT NULL
);
"""


def create_database(path: str) -> None:
    """Create an empty ERP database at `path`, replacing any previous one."""
    db = Path(path)
    db.parent.mkdir(parents=True, exist_ok=True)
    db.unlink(missing_ok=True)
    with sqlite3.connect(db) as conn:
        conn.executescript(SCHEMA_SQL)
    conn.close()  # the context manager only commits; it doesn't close


def foreign_key_violations(path: str) -> list[tuple]:
    """Rows pointing to a missing parent row (PRAGMA foreign_key_check).

    SQLite only enforces foreign keys on connections that enable them (PRAGMA
    foreign_keys = ON), which Spark's JDBC connections don't: check after loading.
    """
    conn = sqlite3.connect(path)
    try:
        return conn.execute("PRAGMA foreign_key_check").fetchall()
    finally:
        conn.close()
