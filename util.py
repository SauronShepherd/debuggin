import time
import os

from pyspark.sql import SparkSession


def execute_test(test_method, java_tool_options="", spark_confs=None):
    """
    Executes a Spark test with custom Spark configs and optional OpenJ9 tracing.
    """

    # Point JAVA_HOME to your Semeru/OpenJ9 JDK (please update this to your own local path)
    os.environ["JAVA_HOME"] = os.path.expanduser(
        "~/Library/Java/JavaVirtualMachines/semeru-17.0.9/Contents/Home"
    )

    # Enable IBM OpenJ9 tracing (e.g., trace calls to TreeNode.generateTreeString)
    os.environ["JAVA_TOOL_OPTIONS"] = java_tool_options

    # Start measuring execution time
    start_time = time.time()

    # Create SparkSession with the provided configuration
    builder = SparkSession.builder
    if spark_confs:
        for key, value in spark_confs.items():
            builder = builder.config(key, value)
    spark = builder.getOrCreate()

    # Run the test logic
    test_method(spark)

    # Print total execution time
    total_time_ms = (time.time() - start_time) * 1000
    print(f"Total execution time: {total_time_ms:.2f} ms")

    # Stop Spark
    spark.stop()
