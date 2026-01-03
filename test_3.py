from pyspark.sql.functions import to_date, col, lit
from util import execute_test


def test_3(spark):
    """
    Creates a large DataFrame with a string column, parses it into dates using `to_date`,
    and performs a no-op write to trigger Spark's query planning.
    """

    NUM_ROWS = 1_000_000

    # Generate DataFrame with a single string column
    # Option 1: empty strings
    df = spark.range(0, NUM_ROWS).select(lit("").alias("str_col"))

    # Option 2: cast numeric id to string
    # df = spark.range(0, NUM_ROWS).select(col("id").cast("string").alias("str_col"))

    # Apply to_date transformation
    df_result = df.withColumn("parsed_date", to_date(col("str_col"), "yyyy-MM-dd"))

    # No-op write (forces planning)
    df_result.write.mode("overwrite").format("noop").save()


# Run the test with OpenJ9 heap dump on DateTimeParseException
execute_test(
    test_3,
    #"-Xdump:heap:events=throw,filter=java/time/format/DateTimeParseException,opts=SYSTHROW",
    "-Xdump:heap:events=throw,filter=java/time/format/DateTimeParseException,opts=SYSTHROW",
    {"spark.sql.ansi.enabled": "false"}
)
