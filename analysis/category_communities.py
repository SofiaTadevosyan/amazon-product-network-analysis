import os

from graphframes import GraphFrame
from pyspark.sql import SparkSession, Window, functions as F


def main():
    os.makedirs("results", exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("amazon_category_communities")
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
    memberships = (
        spark.read.parquet("data/category_membership.parquet")
        .dropDuplicates(["category_id", "id"])
        .cache()
    )

    # lpa receives the undirected relationship in both directions
    lpa_edges = (
        edges.select("src", "dst")
        .union(edges.select(F.col("dst").alias("src"), F.col("src").alias("dst")))
        .cache()
    )

    graph = GraphFrame(vertices, lpa_edges)
    detected = (
        graph.labelPropagation(maxIter=5)
        .select("id", F.col("label").cast("long").alias("community"))
        .cache()
    )

    detected_count = detected.select("community").distinct().count()
    detected_sizes = (
        detected.groupBy("community")
        .count()
        .withColumnRenamed("count", "detected_size")
        .cache()
    )
    ground_sizes = (
        memberships.groupBy("category_id")
        .count()
        .withColumnRenamed("count", "ground_size")
        .cache()
    )

    # overlap between detected communities and snap category communities
    intersections = (
        detected
        .join(memberships, "id", "inner")
        .groupBy("community", "category_id")
        .count()
        .withColumnRenamed("count", "overlap")
    )

    scored = (
        intersections
        .join(detected_sizes, "community")
        .join(ground_sizes, "category_id")
        .withColumn(
            "jaccard",
            F.col("overlap") /
            (F.col("detected_size") + F.col("ground_size") - F.col("overlap"))
        )
    )

    window = Window.partitionBy("community").orderBy(
        F.desc("jaccard"),
        F.desc("overlap")
    )

    best_matches = (
        scored
        .withColumn("rank", F.row_number().over(window))
        .filter(F.col("rank") == 1)
        .drop("rank")
        .cache()
    )

    covered_products = memberships.select("id").distinct().count()
    vertex_count = vertices.count()
    category_coverage = covered_products / vertex_count if vertex_count else 0

    eligible = best_matches.filter(F.col("detected_size") >= 20).cache()
    summary_row = eligible.agg(
        F.count("community").alias("evaluated_communities"),
        F.avg("jaccard").alias("mean_best_jaccard"),
        (
            F.sum(F.col("jaccard") * F.col("detected_size")) /
            F.sum("detected_size")
        ).alias("size_weighted_jaccard")
    ).collect()[0]

    print("\ndetected communities:", detected_count)
    print("ground truth product coverage:", round(category_coverage, 4))
    print("communities evaluated with size >= 20:", summary_row["evaluated_communities"])
    print("mean best category jaccard:", round(summary_row["mean_best_jaccard"] or 0, 4))
    print("size weighted best jaccard:", round(summary_row["size_weighted_jaccard"] or 0, 4))

    print("\nlargest detected communities")
    detected_sizes.orderBy(F.desc("detected_size")).show(20, truncate=False)

    print("\nbest ground truth matches")
    (
        best_matches
        .orderBy(F.desc("detected_size"))
        .show(20, truncate=False)
    )

    detected.write.mode("overwrite").parquet("data/detected_communities.parquet")
    (
        detected_sizes.orderBy(F.desc("detected_size"))
        .limit(200)
        .toPandas()
        .to_csv("results/community_sizes.csv", index=False)
    )
    (
        best_matches.orderBy(F.desc("detected_size"))
        .limit(500)
        .toPandas()
        .to_csv("results/community_ground_truth_matches.csv", index=False)
    )

    summary = spark.createDataFrame([
        (
            int(detected_count),
            float(category_coverage),
            int(summary_row["evaluated_communities"] or 0),
            float(summary_row["mean_best_jaccard"] or 0),
            float(summary_row["size_weighted_jaccard"] or 0)
        )
    ], [
        "detected_communities",
        "ground_truth_product_coverage",
        "evaluated_communities",
        "mean_best_jaccard",
        "size_weighted_best_jaccard"
    ])
    summary.toPandas().to_csv("results/community_validation.csv", index=False)

    eligible.unpersist()
    best_matches.unpersist()
    ground_sizes.unpersist()
    detected_sizes.unpersist()
    detected.unpersist()
    lpa_edges.unpersist()
    memberships.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
