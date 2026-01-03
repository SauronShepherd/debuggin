from pyspark.sql.functions import lit
from pyspark.sql.types import StructType

from util import execute_test


def test_1(spark):
    """
    Repeatedly builds an increasingly large Spark logical plan by:
    - Adding null columns
    - Filtering on non-null (keeps the DataFrame empty)
    - Printing the plan (explain) and the output (show)
    """

    # Start with an empty DataFrame and an explicit empty schema
    empty_schema = StructType()
    df = spark.createDataFrame([], empty_schema)

    # Add 25 columns one by one, each time regenerating a bigger plan
    for i in range(25):
        col_name = f"col{i}"

        # Add a new null column and cache the DataFrame
        df = df.withColumn(col_name, lit(None)).cache()

        # Filter on non-null to force plan expansion (result stays empty)
        df = df.filter(df[col_name].isNotNull())

        # Print the query plan and the (empty) DataFrame
        df.explain()
        df.show()


# Run the test with OpenJ9 tracing enabled
execute_test(
    test_1,
    "-Xtrace:methods={org/apache/spark/sql/catalyst/trees/TreeNode.generateTreeString},print=mt"
)
