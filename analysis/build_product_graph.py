from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import LongType


def main():
    spark = (
        SparkSession.builder
        .appName("amazon_product_graph_build")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # load the undirected snap edge list
    raw_edges = spark.read.text("data/com-amazon.ungraph.txt.gz")
    parts = F.split(F.trim(F.col("value")), r"\s+")

    edges = (
        raw_edges
        .filter(~F.col("value").startswith("#"))
        .select(
            parts.getItem(0).cast(LongType()).alias("u"),
            parts.getItem(1).cast(LongType()).alias("v")
        )
        .dropna()
        .filter(F.col("u") != F.col("v"))
        .select(
            F.least("u", "v").alias("src"),
            F.greatest("u", "v").alias("dst")
        )
        .dropDuplicates(["src", "dst"])
        .cache()
    )

    vertices = (
        edges.select(F.col("src").alias("id"))
        .union(edges.select(F.col("dst").alias("id")))
        .distinct()
        .cache()
    )

    # index each ground truth category line
    category_rdd = (
        spark.read.text("data/com-amazon.top5000.cmty.txt.gz")
        .rdd
        .map(lambda row: row.value.strip())
        .filter(lambda value: bool(value))
        .zipWithIndex()
        .map(lambda item: (int(item[1]), item[0]))
    )

    category_lines = spark.createDataFrame(
        category_rdd,
        ["category_id", "members"]
    )

    memberships = (
        category_lines
        .select(
            "category_id",
            F.explode(F.split(F.col("members"), r"\s+")).alias("id")
        )
        .select(
            "category_id",
            F.col("id").cast(LongType()).alias("id")
        )
        .dropna()
        .dropDuplicates(["category_id", "id"])
        .cache()
    )

    product_count = vertices.count()
    edge_count = edges.count()
    category_count = memberships.select("category_id").distinct().count()
    membership_count = memberships.count()
    covered_products = memberships.select("id").distinct().count()

    print("\nproducts:", product_count)
    print("co-purchase edges:", edge_count)
    print("ground truth categories:", category_count)
    print("category memberships:", membership_count)
    print("products covered by top categories:", covered_products)

    vertices.write.mode("overwrite").parquet("data/product_vertices.parquet")
    edges.write.mode("overwrite").parquet("data/copurchase_edges.parquet")
    memberships.write.mode("overwrite").parquet("data/category_membership.parquet")

    memberships.unpersist()
    vertices.unpersist()
    edges.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
