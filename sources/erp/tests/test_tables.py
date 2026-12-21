"""The simulated ERP's tables, built from tiny hand-built typed events / catalogs."""

from datetime import datetime
from decimal import Decimal

import pytest
from chispa import assert_df_equality

from simulated_erp.tables import (
    CATEGORY_RULES,
    SHIPPING_RATES,
    SUPPLIER_COUNT,
    categories,
    product_catalog,
    products,
    shipping_rates,
    suppliers,
)

EVENTS_DDL = (
    "product_id long, event_time timestamp, category_id long, category_code string, "
    "brand string, price decimal(10,2)"
)
CATALOG_DDL = (
    "product_id long, category_id long, category_code string, brand string, "
    "list_price decimal(10,2)"
)
RULES = {rule[0]: rule[1:] for rule in CATEGORY_RULES}


def test_category_rules_are_consistent():

    prefixes = [rule[0] for rule in CATEGORY_RULES]
    assert "" in prefixes  # the fallback every category matches
    assert len(prefixes) == len(set(prefixes))
    for prefix, margin_min, margin_max, weight_min, weight_max, density in CATEGORY_RULES:
        assert 0 < margin_min <= margin_max < 1, prefix
        assert 0 < weight_min <= weight_max, prefix
        assert density > 0, prefix


def test_product_catalog_keeps_the_first_category_and_the_most_frequent_brand(spark):

    oct1, oct2, dec = datetime(2019, 10, 1), datetime(2019, 10, 2), datetime(2019, 12, 5)
    events = spark.createDataFrame(
        [
            # seen as a phone first, then reclassified in December more often (the source's
            # December reclassification): the first category wins, not the most frequent
            (1, oct1, 10, "phone", "acme", Decimal("10.00")),
            (1, oct2, 10, "phone", "acme", Decimal("12.00")),
            (1, dec, 20, "fridge", None, Decimal("11.00")),
            (1, dec, 20, "fridge", None, Decimal("11.00")),
            (1, dec, 20, "fridge", None, Decimal("11.00")),
            # two categories in the same second: the smaller id, whatever the row order
            (2, oct1, 31, "c31", None, Decimal("5.00")),
            (2, oct1, 30, "c30", None, Decimal("5.00")),
            (3, oct1, 30, "c30", None, Decimal("5.00")),
            (3, oct1, 31, "c31", None, Decimal("5.00")),
        ],
        EVENTS_DDL,
    )

    result = product_catalog(events).orderBy("product_id")

    expected = spark.createDataFrame(
        [
            (1, 10, "phone", "acme", Decimal("12.00")),
            (2, 30, "c30", None, Decimal("5.00")),
            (3, 30, "c30", None, Decimal("5.00")),
        ],
        CATALOG_DDL,
    )
    assert_df_equality(result, expected, ignore_nullable=True)


def test_categories_take_the_most_specific_rule(spark):

    catalog = spark.createDataFrame(
        [
            (1, 1, "appliances.kitchen.refrigerators", None, Decimal("500.00")),
            (2, 2, "appliances.kitchen.kettle", None, Decimal("30.00")),  # parent level rule
            (3, 3, "electronics", None, Decimal("10.00")),  # the rule's exact prefix
            (4, 4, "electronicsx.thing", None, Decimal("10.00")),  # not under "electronics"
            (5, 5, None, None, Decimal("10.00")),  # no code: fallback, department unknown
        ],
        CATALOG_DDL,
    )

    result = categories(catalog).orderBy("category_id")

    def row(category_id, code, department, rule):

        return (category_id, code, department, *RULES[rule])

    expected = spark.createDataFrame(
        [
            row(
                category_id=1,
                code="appliances.kitchen.refrigerators",
                department="appliances",
                rule="appliances.kitchen.refrigerators",
            ),
            row(
                category_id=2,
                code="appliances.kitchen.kettle",
                department="appliances",
                rule="appliances",
            ),
            row(category_id=3, code="electronics", department="electronics", rule="electronics"),
            row(category_id=4, code="electronicsx.thing", department="electronicsx", rule=""),
            row(category_id=5, code=None, department="unknown", rule=""),
        ],
        "category_id long, category_code string, department string, margin_min double, "
        "margin_max double, weight_min_kg double, weight_max_kg double, density_kg_per_l double",
    )
    assert_df_equality(result, expected, ignore_nullable=True)


@pytest.fixture
def erp_products(spark):

    catalog = spark.createDataFrame(
        [
            (1, 1, "electronics.smartphone", "acme", Decimal("200.00")),
            (2, 1, "electronics.smartphone", "acme", Decimal("150.00")),
            (3, 2, "furniture.living_room.sofa", None, Decimal("900.00")),
            (4, 3, None, "zeta", Decimal("0.00")),
        ],
        CATALOG_DDL,
    )
    cats = categories(catalog)
    rows = products(catalog=catalog, categories=cats).orderBy("product_id").collect()
    ranges = {r.category_id: r for r in cats.collect()}
    prices = {r.product_id: r.list_price for r in catalog.collect()}
    return rows, ranges, prices


def test_products_draw_cost_and_weight_inside_their_category_ranges(erp_products):

    rows, ranges, prices = erp_products

    for p in rows:
        rule = ranges[p.category_id]
        assert rule.weight_min_kg <= p.weight_kg <= rule.weight_max_kg
        price = prices[p.product_id]
        if price > 0:
            margin = float((price - p.unit_cost) / price)
            # unit_cost is rounded to cents: allow that much
            tolerance = 0.005 / float(price)
            assert rule.margin_min - tolerance <= margin <= rule.margin_max + tolerance
        else:
            assert p.unit_cost == 0
        # the box holds the product's volume (sides rounded to 1 mm)
        volume = p.length_cm * p.width_cm * p.height_cm
        assert volume == pytest.approx(p.weight_kg / rule.density_kg_per_l * 1000, rel=0.05)
        assert p.length_cm >= p.width_cm


def test_products_get_their_supplier_from_the_brand(erp_products):

    rows, _, _ = erp_products
    by_id = {p.product_id: p for p in rows}

    assert by_id[1].supplier_id == by_id[2].supplier_id  # same brand, same supplier
    assert all(1 <= p.supplier_id <= SUPPLIER_COUNT for p in rows)  # also without a brand


def test_products_are_deterministic(spark, erp_products):

    rows, _, _ = erp_products
    catalog = spark.createDataFrame(
        [(3, 2, "furniture.living_room.sofa", None, Decimal("900.00"))], CATALOG_DDL
    )

    again = products(catalog=catalog, categories=categories(catalog)).collect()

    # the same product, rebuilt alone in another DataFrame, gets the same values
    assert again == [p for p in rows if p.product_id == 3]


def test_suppliers_have_unique_ids_and_names(spark):

    rows = suppliers(spark).collect()

    assert [r.supplier_id for r in rows] == list(range(1, SUPPLIER_COUNT + 1))
    assert len({r.name for r in rows}) == SUPPLIER_COUNT


def test_shipping_rates_cover_every_weight_without_gaps(spark):

    rows = shipping_rates(spark).orderBy("min_kg").collect()

    assert rows[0].min_kg == 0
    for previous, current in zip(rows, rows[1:], strict=False):
        assert current.min_kg == previous.max_kg  # contiguous brackets
        assert current.cost > previous.cost  # heavier costs more
    assert len(rows) == len(SHIPPING_RATES)
