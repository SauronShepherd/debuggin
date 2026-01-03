from pyspark.sql import functions as F

from util import execute_test


def test_2(spark):
    """
    Creates a large DataFrame, writes it to CSV, reads it back with a fixed schema,
    performs some historical year calculations, and triggers a no-op write to force
    Spark query planning.
    """

    OUTPUT_PATH = "data"

    # Create a large DataFrame safely
    print("Creating large DataFrame...")
    ROW_COUNT = spark.sparkContext.defaultParallelism * 1000

    df = spark.range(ROW_COUNT).selectExpr(
        "1 as id",
        "'Tutankhamun' as name",
        "'18th Dynasty' as dynasty",
        "'1332 BC' as reign_start",
        "'1323 BC' as reign_end",
        "'1341 BC' as birth_year",
        "'1323 BC' as death_year",
        "'Valley of the Kings' as burial_site"
    )
    schema = df.schema  # Save schema for reading CSV back

    # Write to CSV
    print("Writing CSV...")
    (
        df.write
        .mode("overwrite")
        .option("header", True)
        .option("compression", "gzip")
        .csv(OUTPUT_PATH)
    )

    # Read back CSV (no inference!)
    print("Reading CSV back...")
    df3 = spark.read.csv(
        OUTPUT_PATH,
        multiLine=False,
        header=True,
        schema=schema  # Use schema to avoid slow inference
    )

    # Add calculations
    print("Adding some calculations...")

    # Helper: convert "1332 BC" -> -1332
    def bc_to_int(col):
        return -F.regexp_replace(col, " BC", "").cast("int")

    df4 = (
        df3
        .withColumn("reign_start_int", bc_to_int(F.col("reign_start")))
        .withColumn("reign_end_int", bc_to_int(F.col("reign_end")))
        .withColumn("birth_year_int", bc_to_int(F.col("birth_year")))
        .withColumn("death_year_int", bc_to_int(F.col("death_year")))
        .withColumn("reign_duration", F.col("reign_end_int") - F.col("reign_start_int") + F.lit(1))
        .withColumn("age_at_death_calc", F.col("death_year_int") - F.col("birth_year_int") + F.lit(1))
    )

    # Trigger computation
    df4.cache().show(1, truncate=False)

    # No-op write (forces planning)
    print("Doing noop write...")
    (
        df4.write
        .format("noop")
        .mode("overwrite")
        .option("header", True)
        .save()
    )


# Run the test with OpenJ9 tracing enabled
execute_test(
    test_2,
    "-Xtrace:trigger=method{java/lang/Throwable.<init>,jstacktrace,sleep},print=mt,sleeptime=500,stackdepth=5"
    # Alternative: "-Xdump:heap:events=throw,filter=com/*,opts=SYSTHROW"
)
