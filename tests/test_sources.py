"""Readers of the source systems: the ERP's tables through JDBC (a tiny SQLite file)."""

import sqlite3

import pytest
from chispa import assert_df_equality

from sales_pipeline.sources import ERP_JDBC_PROPERTIES, read_erp_table

# Ids beyond 32 bits, like the ERP's (category ids reach ~2.1e18)
BIG = 2053013555631882655


@pytest.fixture
def erp_db(tmp_path):
    path = tmp_path / "erp.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE products (product_id BIGINT PRIMARY KEY, category_id BIGINT NOT NULL,
                               brand TEXT, unit_cost NUMERIC(10, 2) NOT NULL);
        CREATE TABLE suppliers (supplier_id INTEGER PRIMARY KEY, name TEXT NOT NULL);
        """
    )
    conn.executemany(
        "INSERT INTO products VALUES (?, ?, ?, ?)",
        [(1000000 + i * 997, BIG, f"brand{i % 3}", 10.5 + i) for i in range(20)]
        + [(100064491, BIG + 1, None, 0)],  # far from the rest: the last range gets it
    )
    conn.execute("INSERT INTO suppliers VALUES (1, 'Acme')")
    conn.commit()
    conn.close()
    return str(path)


def test_bigint_ids_are_read_as_bigint(spark, erp_db):
    products = read_erp_table(spark=spark, db_path=erp_db, table="products")

    assert products.schema.simpleString() == (
        "struct<product_id:bigint,category_id:bigint,brand:string,unit_cost:decimal(10,2)>"
    )
    assert products.filter("category_id = 2053013555631882656").count() == 1  # exact, > 2^53


def test_products_are_read_in_parallel_without_losing_rows(spark, erp_db):
    products = read_erp_table(spark=spark, db_path=erp_db, table="products")

    assert products.rdd.getNumPartitions() == 4
    assert products.count() == 21
    assert products.select("product_id").distinct().count() == 21


def test_small_tables_are_read_in_one_go(spark, erp_db):
    suppliers = read_erp_table(spark=spark, db_path=erp_db, table="suppliers")

    assert suppliers.rdd.getNumPartitions() == 1
    assert_df_equality(
        suppliers,
        spark.createDataFrame([(1, "Acme")], "supplier_id int, name string"),
        ignore_nullable=True,
        ignore_metadata=True,  # the JDBC reader annotates each field (e.g. its SQL scale)
    )


def test_the_erp_is_opened_read_only(spark, erp_db):
    rows = spark.createDataFrame([(2, "Other")], "supplier_id int, name string")

    with pytest.raises(Exception, match="SQLITE_READONLY"):
        rows.write.mode("append").jdbc(
            f"jdbc:sqlite:{erp_db}",
            "suppliers",
            properties=ERP_JDBC_PROPERTIES,
        )


def test_an_empty_table_is_read_without_bounds(spark, tmp_path):
    path = tmp_path / "empty.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE products (product_id BIGINT PRIMARY KEY, category_id BIGINT)")
    conn.close()

    assert read_erp_table(spark=spark, db_path=str(path), table="products").count() == 0
