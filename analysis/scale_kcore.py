import os
import time

import pandas as pd
from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F


FRACTIONS = [0.20, 0.40, 0.60, 0.80, 1.00]


def main():
    os.makedirs("results", exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("amazon_kcore_scaling")
        .master("local[4]")
        .config(
            "spark.jars.packages",
            "io.graphframes:graphframes-spark3_2.12:0.12.3"
        )
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    source = spark.read.parquet("data/copurchase_edges.parquet").cache()
    source.count()
    rows = []

    print("\nk-core graph size benchmark")

    for fraction in FRACTIONS:
        if fraction < 1.0:
            edges = source.sample(False, fraction, seed=73).cache()
        else:
            edges = source.cache()

        vertices = (
            edges.select(F.col("src").alias("id"))
            .union(edges.select(F.col("dst").alias("id")))
            .distinct()
            .cache()
        )

        edge_count = edges.count()
        vertex_count = vertices.count()
        graph = GraphFrame(vertices, edges)

        start = time.perf_counter()
        cores = graph.k_core(
            checkpoint_interval=2,
            use_local_checkpoints=True
        ).cache()
        max_k = cores.agg(F.max("kcore").alias("max_kcore")).collect()[0]["max_kcore"]
        elapsed = time.perf_counter() - start

        print(
            int(fraction * 100),
            "percent",
            vertex_count,
            "vertices",
            edge_count,
            "edges",
            "max k-core",
            max_k,
            round(elapsed, 3),
            "seconds"
        )

        rows.append({
            "fraction": fraction,
            "vertices": vertex_count,
            "edges": edge_count,
            "max_kcore": max_k,
            "seconds": elapsed
        })

        cores.unpersist()
        vertices.unpersist()
        edges.unpersist()
        spark.catalog.clearCache()

    pd.DataFrame(rows).to_csv("results/kcore_scaling.csv", index=False)
    source.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
