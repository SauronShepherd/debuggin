from pyspark.sql.functions import rand
from util import execute_test


def test_4(spark):
    """
    Builds two large DataFrames with random join keys, performs a shuffle-heavy join,
    then triggers a second shuffle via groupBy + aggregation.
    Finally executes a no-op write to force Spark to materialize the full plan.
    """

    NUM_ROWS = 100_000_000

    # Generate two large DataFrames with random join keys
    # Using random keys ensures data is not co-located and forces a full shuffle on join.
    df1 = spark.range(0, NUM_ROWS).withColumn("join_key", (rand() * 100_000).cast("int"))
    df2 = spark.range(0, NUM_ROWS).withColumn("join_key", (rand() * 100_000).cast("int"))

    # SHUFFLE operation: Join
    # Spark must repartition both DataFrames so matching keys end up on the same executor.
    df_joined = df1.join(df2, "join_key")

    # SHUFFLE operation: groupBy + count
    # Aggregation after the join forces a second shuffle.
    df_result = df_joined.groupBy("join_key").count()

    # Trigger the plan with a no-op write
    df_result.write.mode("overwrite").format("noop").save()


# Run the test with OpenJ9 GC verbosity enabled
execute_test(
    test_4,
    #
    # Settings #1 - No tuning
    #
    spark_confs = {
        "spark.driver.extraJavaOptions": "-verbose:gc"
    }
    #
    # Settings #2 - Increasing max memory
    #
    #"-verbose:gc",
    #spark_confs = {
    #    "spark.driver.extraJavaOptions": "-verbose:gc",
    #    "spark.driver.memory": "2g",
    #}
    #
    # Settings #3 - Increasing partitions
    #
    #spark_confs = {
    #    "spark.driver.extraJavaOptions": "-verbose:gc",
    #    "spark.driver.memory": "2g",
    #    "spark.sql.shuffle.partitions": "800"
    #}
    #
    # Settings #4 - Increasing initial memory
    #
    #spark_confs = {
    #    "spark.driver.extraJavaOptions": "-verbose:gc -Xms2g",
    #    "spark.driver.memory": "2g",
    #}
    #
    # Settings #5 - Decreasing partitions
    #
    #spark_confs = {
    #    "spark.driver.extraJavaOptions": "-verbose:gc -Xms2g",
    #    "spark.driver.memory": "2g",
    #    "spark.sql.shuffle.partitions": "100"
    #}
    #
    # Settings #6 - Increasing Nursery
    #
    #spark_confs = {
    #    "spark.driver.extraJavaOptions": "-verbose:gc -Xms2g -Xmn1g",
    #    "spark.driver.memory": "2g",
    #    "spark.sql.shuffle.partitions": "100"
    #}
    #
    # Settings #7 - Enabling GC allocation tracing
    #
    #spark_confs = {
    #    "spark.driver.extraJavaOptions": "-Xtgc:allocation -Xms2g",
    #    "spark.driver.memory": "2g",
    #    "spark.sql.shuffle.partitions": "100"
    #}
    #
    # Settings #8 - Enabling Spark offHeap memory
    #
    #spark_confs = {
    #    "spark.driver.extraJavaOptions": "-Xtgc:allocation -Xms2g",
    #    "spark.driver.memory": "2g",
    #    "spark.sql.shuffle.partitions": "100",
    #    "spark.memory.offHeap.enabled": "true",
    #    "spark.memory.offHeap.size": "1g"
    #}
)
