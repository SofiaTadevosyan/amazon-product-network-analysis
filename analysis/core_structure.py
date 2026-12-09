import os

from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F


def main():
    os.makedirs("results", exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("amazon_kcore_structure")
        .master("local[4]")
        .config(
            "spark.jars.packages",
            "io.graphframes:graphframes-spark3_2.12:0.12.3"
        )
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    vertices = spark.read.parquet("data/product_vertices.parquet")
    edges = spark.read.parquet("data/copurchase_edges.parquet")
    scores = spark.read.parquet("data/product_scores.parquet")

    graph = GraphFrame(vertices, edges)

    # graphframes symmetrizes the undirected edges internally for k-core
    cores = (
        graph.k_core(
            checkpoint_interval=2,
            use_local_checkpoints=True
        )
        .cache()
    )

    max_k = cores.agg(F.max("kcore").alias("max_kcore")).collect()[0]["max_kcore"]
    max_core_size = cores.filter(F.col("kcore") == max_k).count()

    print("\nmaximum k-core:", max_k)
    print("products in maximum core:", max_core_size)

    distribution = (
        cores.groupBy("kcore")
        .count()
        .orderBy(F.desc("kcore"))
        .cache()
    )

    print("\nk-core distribution")
    distribution.show(30, truncate=False)

    core_products = (
        cores.select("id", "kcore")
        .join(
            scores.select("id", "degree", "pagerank"),
            "id",
            "left"
        )
        .orderBy(F.desc("kcore"), F.desc("pagerank"))
    )

    print("\nproducts deepest in the network core")
    core_products.show(20, truncate=False)

    cores.write.mode("overwrite").parquet("data/product_kcore.parquet")
    distribution.toPandas().to_csv("results/kcore_distribution.csv", index=False)
    (
        core_products.limit(100)
        .toPandas()
        .to_csv("results/top_core_products.csv", index=False)
    )

    distribution.unpersist()
    cores.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
