"""The ERP database's schema and checks (pure Python: sqlite3, no Spark)."""

import sqlite3

from simulated_erp import database as erp


def table_names(path) -> list[str]:

    conn = sqlite3.connect(path)
    try:
        rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY rowid")
        return [name for (name,) in rows]
    finally:
        conn.close()


def test_create_database_creates_every_table_in_foreign_key_order(tmp_path):

    db = tmp_path / "erp" / "erp.db"  # the folder doesn't exist yet

    erp.create_database(str(db))

    assert table_names(db) == list(erp.TABLES)


def test_create_database_replaces_a_previous_one(tmp_path):

    db = str(tmp_path / "erp.db")
    erp.create_database(db)
    conn = sqlite3.connect(db)
    with conn:
        conn.execute("INSERT INTO suppliers VALUES (1, 'old', 'nowhere')")
    conn.close()

    erp.create_database(db)

    conn = sqlite3.connect(db)
    assert conn.execute("SELECT count(*) FROM suppliers").fetchone() == (0,)
    conn.close()


def test_foreign_key_violations_finds_products_without_parent(tmp_path):

    db = str(tmp_path / "erp.db")
    erp.create_database(db)
    conn = sqlite3.connect(db)  # foreign keys not enforced: like Spark's JDBC connections
    with conn:
        conn.execute("INSERT INTO categories VALUES (1, 'a', 'a', 0.1, 0.2, 1, 2, 0.3)")
        conn.execute("INSERT INTO suppliers VALUES (1, 's', 'c')")
        conn.execute("INSERT INTO products VALUES (10, 1, NULL, 1, 5.00, 1, 1, 1, 1, 'x')")
        conn.execute("INSERT INTO products VALUES (11, 99, NULL, 1, 5.00, 1, 1, 1, 1, 'x')")
    conn.close()

    violations = erp.foreign_key_violations(db)

    assert [(table, parent) for table, _, parent, _ in violations] == [("products", "categories")]


def test_jdbc_url():

    assert erp.jdbc_url("data/source/erp/erp.db") == "jdbc:sqlite:data/source/erp/erp.db"
