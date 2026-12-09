import os

from pyspark.sql import SparkSession, functions as F


def main():
    os.makedirs("results", exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("amazon_bridge_products")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    edges = spark.read.parquet("data/copurchase_edges.parquet")
    communities = spark.read.parquet("data/detected_communities.parquet")
    scores = (
        spark.read.parquet("data/product_scores.parquet")
        .select("id", "degree", "pagerank")
    )
    cores = (
        spark.read.parquet("data/product_kcore.parquet")
        .select("id", "kcore")
    )

    src_labels = communities.select(
        F.col("id").alias("src"),
        F.col("community").alias("src_community")
    )
    dst_labels = communities.select(
        F.col("id").alias("dst"),
        F.col("community").alias("dst_community")
    )

    labelled = (
        edges
        .join(src_labels, "src")
        .join(dst_labels, "dst")
        .withColumn(
            "cross_community",
            (F.col("src_community") != F.col("dst_community")).cast("int")
        )
        .cache()
    )

    endpoint_rows = (
        labelled.select(
            F.col("src").alias("id"),
            F.lit(1).alias("edge_count"),
            F.col("cross_community").alias("cross_edges")
        )
        .union(
            labelled.select(
                F.col("dst").alias("id"),
                F.lit(1).alias("edge_count"),
                F.col("cross_community").alias("cross_edges")
            )
        )
    )

    bridges = (
        endpoint_rows
        .groupBy("id")
        .agg(
            F.sum("edge_count").alias("degree_from_edges"),
            F.sum("cross_edges").alias("cross_community_edges")
        )
        .withColumn(
            "bridge_ratio",
            F.col("cross_community_edges") / F.col("degree_from_edges")
        )
        .join(scores, "id", "left")
        .join(cores, "id", "left")
        .filter(F.col("degree_from_edges") >= 10)
        .cache()
    )

    total_edges = labelled.count()
    cross_edges = labelled.filter(F.col("cross_community") == 1).count()
    cross_ratio = cross_edges / total_edges if total_edges else 0

    print("\ncross-community edges:", cross_edges)
    print("all edges:", total_edges)
    print("cross-community edge ratio:", round(cross_ratio, 4))

    print("\ntop bridge products")
    (
        bridges
        .orderBy(F.desc("cross_community_edges"), F.desc("bridge_ratio"))
        .show(25, truncate=False)
    )

    (
        bridges
        .orderBy(F.desc("cross_community_edges"), F.desc("bridge_ratio"))
        .limit(150)
        .toPandas()
        .to_csv("results/bridge_products.csv", index=False)
    )

    spark.createDataFrame([
        (int(total_edges), int(cross_edges), float(cross_ratio))
    ], [
        "edge_count",
        "cross_community_edges",
        "cross_community_ratio"
    ]).toPandas().to_csv("results/bridge_summary.csv", index=False)

    bridges.unpersist()
    labelled.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
