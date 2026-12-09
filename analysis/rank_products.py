import os

from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F


def main():
    os.makedirs("results", exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("amazon_product_importance")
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

    # degree for an undirected edge list
    degree = (
        edges.select(F.col("src").alias("id"))
        .union(edges.select(F.col("dst").alias("id")))
        .groupBy("id")
        .count()
        .withColumnRenamed("count", "degree")
        .cache()
    )

    # pagerank needs both directions for this undirected network
    pagerank_edges = (
        edges.select("src", "dst")
        .union(edges.select(F.col("dst").alias("src"), F.col("src").alias("dst")))
        .cache()
    )

    graph = GraphFrame(vertices, pagerank_edges)
    ranked_graph = graph.pageRank(resetProbability=0.15, maxIter=10)

    scores = (
        degree
        .join(ranked_graph.vertices.select("id", "pagerank"), "id", "inner")
        .cache()
    )

    print("\ntop products by degree")
    scores.orderBy(F.desc("degree")).show(20, truncate=False)

    print("\ntop products by pagerank")
    scores.orderBy(F.desc("pagerank")).show(20, truncate=False)

    print("\ndegree pagerank correlation")
    scores.select(F.corr("degree", "pagerank").alias("correlation")).show()

    scores.write.mode("overwrite").parquet("data/product_scores.parquet")
    (
        scores.orderBy(F.desc("pagerank"))
        .limit(100)
        .toPandas()
        .to_csv("results/product_importance.csv", index=False)
    )

    ranked_graph.vertices.unpersist()
    ranked_graph.edges.unpersist()
    scores.unpersist()
    pagerank_edges.unpersist()
    degree.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
