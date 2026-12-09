import os

import matplotlib.pyplot as plt
import pandas as pd


def save(path):
    plt.tight_layout()
    plt.savefig(path, dpi=160, bbox_inches="tight")
    plt.close()


def main():
    os.makedirs("results/figures", exist_ok=True)

    importance = pd.read_csv("results/product_importance.csv")
    core_distribution = pd.read_csv("results/kcore_distribution.csv")
    communities = pd.read_csv("results/community_sizes.csv")
    matches = pd.read_csv("results/community_ground_truth_matches.csv")
    bridges = pd.read_csv("results/bridge_products.csv")
    scaling = pd.read_csv("results/kcore_scaling.csv")

    top_rank = importance.sort_values("pagerank", ascending=False).head(15).sort_values("pagerank")
    plt.figure(figsize=(9, 6))
    plt.barh(top_rank["id"].astype(str), top_rank["pagerank"])
    plt.xlabel("PageRank")
    plt.ylabel("Product id")
    plt.title("Top products by PageRank")
    save("results/figures/top_pagerank_products.png")

    core_plot = core_distribution.sort_values("kcore").tail(25)
    plt.figure(figsize=(9, 6))
    plt.bar(core_plot["kcore"].astype(str), core_plot["count"])
    plt.xlabel("k-core value")
    plt.ylabel("Products")
    plt.title("Dense-core structure of the product network")
    plt.xticks(rotation=45)
    save("results/figures/kcore_distribution.png")

    largest = communities.head(15).sort_values("detected_size")
    plt.figure(figsize=(9, 6))
    plt.barh(largest["community"].astype(str), largest["detected_size"])
    plt.xlabel("Products")
    plt.ylabel("Detected community")
    plt.title("Largest detected product communities")
    save("results/figures/community_sizes.png")

    validation = matches[matches["detected_size"] >= 20].head(20).sort_values("jaccard")
    plt.figure(figsize=(9, 6))
    plt.barh(validation["community"].astype(str), validation["jaccard"])
    plt.xlabel("Best Jaccard overlap")
    plt.ylabel("Detected community")
    plt.title("Detected communities compared with SNAP categories")
    save("results/figures/community_category_overlap.png")

    top_bridges = bridges.head(15).sort_values("cross_community_edges")
    plt.figure(figsize=(9, 6))
    plt.barh(top_bridges["id"].astype(str), top_bridges["cross_community_edges"])
    plt.xlabel("Cross-community edges")
    plt.ylabel("Product id")
    plt.title("Products connecting different communities")
    save("results/figures/bridge_products.png")

    scaling = scaling.sort_values("edges")
    plt.figure(figsize=(8, 6))
    plt.plot(scaling["edges"], scaling["seconds"], marker="o")
    plt.xlabel("Edges")
    plt.ylabel("k-core runtime in seconds")
    plt.title("k-core scalability with graph size")
    save("results/figures/kcore_scalability.png")

    print("created 6 figures")


if __name__ == "__main__":
    main()
