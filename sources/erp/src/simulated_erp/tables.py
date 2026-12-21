"""The simulated ERP's tables (TODO 4.4), derived from the products seen in the events.

Deterministic without saving any state: every "random" value is drawn from a hash of the
row's key and a salt (`_draw`), so rebuilding the ERP from the same events gives exactly
the same tables.

How the values are made up:
- each category gets ranges from CATEGORY_RULES, the most specific matching prefix winning
  ("appliances.kitchen.refrigerators" over "appliances"; "" matches everything);
- each product draws its margin and weight inside its category's ranges;
  `unit_cost = list_price x (1 - margin)`, the list price being the highest price the
  product was seen at (so discounts later eat into the margin, as in real life);
- the package's dimensions follow from the weight and the category's packed density;
- the supplier comes from the brand (one brand, one supplier).
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

# (prefix, margin_min, margin_max, weight_min_kg, weight_max_kg, density_kg_per_l)
# Density is of the packed product: low density means a big, light box, which carriers
# charge by volume (volumetric weight), e.g. TVs, pillows, sofas.
CATEGORY_RULES: list[tuple[str, float, float, float, float, float]] = [
    ("", 0.15, 0.40, 0.2, 10.0, 0.30),  # fallback, incl. the categories without a code
    ("accessories", 0.45, 0.65, 0.1, 1.0, 0.20),
    ("apparel", 0.40, 0.65, 0.2, 1.2, 0.15),
    ("apparel.shoes", 0.40, 0.60, 0.6, 1.5, 0.12),
    ("appliances", 0.15, 0.30, 1.0, 6.0, 0.20),
    ("appliances.environment.air_conditioner", 0.15, 0.25, 25.0, 45.0, 0.20),
    ("appliances.environment.water_heater", 0.15, 0.25, 15.0, 35.0, 0.15),
    ("appliances.kitchen.dishwasher", 0.15, 0.25, 30.0, 50.0, 0.20),
    ("appliances.kitchen.hob", 0.15, 0.25, 5.0, 15.0, 0.20),
    ("appliances.kitchen.hood", 0.15, 0.25, 5.0, 15.0, 0.10),
    ("appliances.kitchen.oven", 0.15, 0.25, 25.0, 50.0, 0.25),
    ("appliances.kitchen.refrigerators", 0.15, 0.25, 50.0, 90.0, 0.15),
    ("appliances.kitchen.washer", 0.15, 0.25, 50.0, 80.0, 0.20),
    ("auto", 0.20, 0.40, 0.3, 5.0, 0.40),
    ("computers", 0.08, 0.18, 0.3, 3.0, 0.30),
    ("computers.desktop", 0.08, 0.15, 6.0, 15.0, 0.20),
    ("computers.notebook", 0.06, 0.12, 1.5, 3.0, 0.30),
    ("computers.peripherals.monitor", 0.08, 0.15, 3.0, 8.0, 0.15),
    ("computers.peripherals.printer", 0.10, 0.20, 4.0, 12.0, 0.20),
    ("construction", 0.25, 0.40, 1.0, 8.0, 0.50),
    ("construction.tools.generator", 0.20, 0.35, 20.0, 80.0, 0.40),
    ("construction.tools.welding", 0.20, 0.35, 5.0, 25.0, 0.50),
    ("country_yard", 0.25, 0.45, 3.0, 30.0, 0.20),
    ("electronics", 0.08, 0.18, 0.2, 3.0, 0.40),
    ("electronics.audio.music_tools.piano", 0.15, 0.30, 10.0, 40.0, 0.20),
    ("electronics.audio.subwoofer", 0.15, 0.30, 5.0, 20.0, 0.25),
    ("electronics.smartphone", 0.05, 0.12, 0.15, 0.25, 0.50),
    ("electronics.video.tv", 0.08, 0.15, 6.0, 30.0, 0.15),
    ("furniture", 0.30, 0.50, 5.0, 40.0, 0.15),
    ("furniture.bedroom.bed", 0.30, 0.50, 40.0, 90.0, 0.15),
    ("furniture.bedroom.blanket", 0.40, 0.60, 0.5, 3.0, 0.05),
    ("furniture.bedroom.pillow", 0.40, 0.60, 0.3, 1.5, 0.05),
    ("furniture.living_room.sofa", 0.30, 0.50, 35.0, 80.0, 0.10),
    ("kids", 0.30, 0.50, 0.3, 5.0, 0.15),
    ("kids.carriage", 0.25, 0.40, 8.0, 15.0, 0.10),
    ("medicine", 0.25, 0.40, 0.3, 1.0, 0.30),
    ("sport", 0.25, 0.45, 1.0, 10.0, 0.20),
    ("sport.bicycle", 0.20, 0.35, 10.0, 18.0, 0.10),
    ("sport.trainer", 0.25, 0.40, 20.0, 60.0, 0.20),
    ("stationery", 0.35, 0.55, 0.1, 0.5, 0.50),
]
RULES_DDL = (
    "prefix string, margin_min double, margin_max double, weight_min_kg double, "
    "weight_max_kg double, density_kg_per_l double"
)

SUPPLIER_COUNT = 50
_SUPPLIER_NAMES = (
    "Northwind",
    "Bluestone",
    "Silverline",
    "Redwood",
    "Greenfield",
    "Ironbridge",
    "Goldcrest",
    "Brightwater",
    "Highland",
    "Oakridge",
)
_SUPPLIER_KINDS = ("Trading", "Distribution", "Supply", "Imports", "Wholesale")
_COUNTRIES = (
    "China",
    "Germany",
    "United States",
    "South Korea",
    "Japan",
    "Poland",
    "Turkey",
    "Italy",
    "Vietnam",
    "Russia",
)

# The carrier's price per shipment, by billable weight bracket [min_kg, max_kg).
# Billable weight = max(real weight, volumetric weight); volumetric = L x W x H (cm) / 5000.
SHIPPING_RATES: list[tuple[float, float, str]] = [
    (0.0, 1.0, "5.90"),
    (1.0, 3.0, "8.90"),
    (3.0, 10.0, "14.90"),
    (10.0, 30.0, "29.90"),
    (30.0, 70.0, "59.90"),
    (70.0, 1000.0, "119.90"),
]

# Our ERP's costs exist since before the events start (2019-10-01)
COSTS_VALID_FROM = "2019-09-30 00:00:00"


def _draw(salt: str, key: str) -> Column:
    """A deterministic pseudo-random number in [0, 1) from the hash of a column and a salt.

    Different salts give independent draws for the same key (margin, weight, ...).
    """

    return F.pmod(F.xxhash64(F.lit(salt), F.col(key)), F.lit(1_000_000)) / 1_000_000


def _between(low: str, high: str, draw: Column) -> Column:

    return F.col(low) + (F.col(high) - F.col(low)) * draw


def product_catalog(events: DataFrame) -> DataFrame:
    """One row per product seen in the (typed) events.

    - category: the **first** one the product was seen with. In December the source
      reclassifies most products (60% of those seen before), often absurdly (headphones
      become bicycles, a phone a refrigerator), while October and November agree: the
      most frequent category would often be December's;
    - brand: the most frequent one (nulls ignored);
    - list price: the highest price it was seen at.
    """

    # Ties (same second) broken by the category itself, so the result never depends on
    # the order Spark happens to see the rows in
    first_seen = F.struct("event_time", "category_id")
    return events.groupBy("product_id").agg(
        F.min_by("category_id", first_seen).alias("category_id"),
        F.min_by("category_code", first_seen).alias("category_code"),
        # deterministic=True: on a tie, always the same value (the smallest)
        F.mode("brand", deterministic=True).alias("brand"),
        F.max("price").alias("list_price"),
    )


def categories(catalog: DataFrame) -> DataFrame:
    """The ERP's categories: one row per category_id, with the ranges of its best rule."""

    rules = catalog.sparkSession.createDataFrame(CATEGORY_RULES, RULES_DDL)
    seen = catalog.groupBy("category_id").agg(
        F.mode("category_code", deterministic=True).alias("category_code")
    )
    code = F.coalesce(F.col("category_code"), F.lit(""))
    # A non-equi join (on a condition, not key equality) with a tiny table: every rule
    # whose prefix is the code itself or one of its parent levels
    matches = seen.join(
        F.broadcast(rules),
        (F.col("prefix") == "")
        | (code == F.col("prefix"))
        | code.startswith(F.concat(F.col("prefix"), F.lit("."))),
    )
    range_columns = [
        "margin_min",
        "margin_max",
        "weight_min_kg",
        "weight_max_kg",
        "density_kg_per_l",
    ]
    best = matches.groupBy("category_id", "category_code").agg(
        # the most specific rule: the longest matching prefix
        F.max_by(F.struct(*range_columns), F.length("prefix")).alias("rule")
    )
    return best.select(
        "category_id",
        "category_code",
        F.coalesce(F.split("category_code", r"\.")[0], F.lit("unknown")).alias("department"),
        *[F.col(f"rule.{c}").alias(c) for c in range_columns],
    )


def suppliers(spark: SparkSession) -> DataFrame:
    """SUPPLIER_COUNT suppliers, ids 1..N, with made-up names and countries."""

    rows = [
        (
            i + 1,
            f"{_SUPPLIER_NAMES[i % len(_SUPPLIER_NAMES)]} "
            f"{_SUPPLIER_KINDS[i // len(_SUPPLIER_NAMES)]}",
            _COUNTRIES[(i * 7) % len(_COUNTRIES)],
        )
        for i in range(SUPPLIER_COUNT)
    ]
    return spark.createDataFrame(rows, "supplier_id int, name string, country string")


def products(catalog: DataFrame, categories: DataFrame) -> DataFrame:
    """The ERP's products: supplier, unit cost, weight and package dimensions."""

    margin = _between(
        low="margin_min", high="margin_max", draw=_draw(salt="margin", key="product_id")
    )
    # to the gram: each product its own weight, even in a narrow range (phones: 150-250 g)
    weight = F.round(
        _between(
            low="weight_min_kg", high="weight_max_kg", draw=_draw(salt="weight", key="product_id")
        ),
        3,
    )
    # A box of the product's volume, its sides 1.0-1.8x and 0.6-1.0x the side of a cube
    volume_cm3 = F.col("weight_kg") / F.col("density_kg_per_l") * 1000
    cube_side = F.pow(volume_cm3, 1 / 3)
    length = cube_side * (1.0 + 0.8 * _draw(salt="length", key="product_id"))
    width = cube_side * (0.6 + 0.4 * _draw(salt="width", key="product_id"))
    supplier_key = F.coalesce(F.col("brand"), F.col("product_id").cast("string"))
    return (
        catalog.join(F.broadcast(categories.drop("category_code")), "category_id")
        .withColumn("weight_kg", weight)
        .withColumn("length_cm", F.round(length, 1))
        .withColumn("width_cm", F.round(width, 1))
        .withColumn("height_cm", F.round(volume_cm3 / (length * width), 1))
        .select(
            "product_id",
            "category_id",
            "brand",
            # one brand, one supplier; products without a brand: by their own id
            (F.pmod(F.xxhash64(F.lit("supplier"), supplier_key), F.lit(SUPPLIER_COUNT)) + 1)
            .cast("int")
            .alias("supplier_id"),
            F.round(F.col("list_price") * (1 - margin), 2).cast("decimal(10,2)").alias("unit_cost"),
            "weight_kg",
            "length_cm",
            "width_cm",
            "height_cm",
            F.lit(COSTS_VALID_FROM).alias("updated_at"),
        )
    )


def shipping_rates(spark: SparkSession) -> DataFrame:
    """The carrier's price table (SHIPPING_RATES)."""

    return spark.createDataFrame(
        SHIPPING_RATES, "min_kg double, max_kg double, cost string"
    ).withColumn("cost", F.col("cost").cast("decimal(10,2)"))
