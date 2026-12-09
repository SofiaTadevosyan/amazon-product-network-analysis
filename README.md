# Amazon Product Network: Communities, Dense Cores and Bridge Products

**Student:** Sofya Tadevosyan  
**Course:** Graph Mining and Models for Big Data

This project analyzes the SNAP Amazon product co-purchasing network using Apache Spark and GraphFrames. The study combines course-standard centrality methods with dense-core analysis, community validation against external product-category communities, bridge-product analysis and a scalability experiment.

## Dataset

The project uses the SNAP Amazon co-purchasing network and the accompanying top 5,000 ground-truth communities.

- **334,863 products**
- **925,872 undirected co-purchase edges**
- **5,000 supplied ground-truth communities**
- **16,716 products covered by the supplied category subset**

Raw SNAP files are not committed to the repository. Download them with:

```bash
./setup/download_amazon.sh
```

## Research questions

1. Which products are structurally important according to degree and PageRank?
2. Which products belong to the densest structural core of the network?
3. How closely do detected communities match the supplied Amazon product-category communities?
4. Which products act as bridges between different detected communities?
5. How does k-core computation behave as graph size increases?

## Graph model

- **vertex:** Amazon product id
- **edge:** co-purchase relationship
- **graph type:** homogeneous, undirected, unweighted
- **external labels:** SNAP product-category communities

## Methods

- degree centrality
- PageRank
- k-core decomposition
- Label Propagation community detection
- Jaccard overlap with ground-truth communities
- cross-community bridge-product analysis
- k-core scalability benchmarking

## Main results

- Degree and PageRank are strongly related: **Pearson correlation = 0.9649**.
- Product **548091** has the highest observed PageRank (**123.28**) and degree (**549**).
- The maximum k-core is **6**, containing **497 products**.
- Label Propagation detects **34,099 communities**.
- Among the **216** detected communities evaluated against available category ground truth, mean best Jaccard overlap is **0.4838** and the size-weighted value is **0.4081**.
- The supplied top-5,000 category set covers about **4.99%** of graph vertices, so community validation is necessarily partial.
- **434,691 of 925,872 edges (46.95%)** cross detected community boundaries.
- Product **548091** is also the strongest bridge by cross-community edge count: **498 of 549** incident edges cross communities.

## Scalability experiment

| Graph fraction | Vertices | Edges | Max k-core | Runtime (s) |
| ---: | ---: | ---: | ---: | ---: |
| 20% | 203,894 | 184,911 | 3 | 13.460 |
| 40% | 280,156 | 369,786 | 4 | 13.327 |
| 60% | 312,934 | 555,068 | 5 | 13.448 |
| 80% | 327,617 | 740,354 | 5 | 21.456 |
| 100% | 334,863 | 925,872 | 6 | 18.873 |

Runtime is not perfectly monotonic because the experiment runs locally and Spark scheduling/cache overhead affects individual measurements. The full graph nevertheless demonstrates that the implementation processes the complete 925,872-edge network using the same distributed DataFrame/GraphFrames pipeline.

## Repository structure

```text
amazon-product-network-analysis/
├── analysis/
│   ├── build_product_graph.py
│   ├── rank_products.py
│   ├── core_structure.py
│   ├── category_communities.py
│   ├── bridge_products.py
│   ├── scale_kcore.py
│   └── make_figures.py
├── setup/
│   └── download_amazon.sh
├── data/
│   └── .gitkeep
├── results/
│   ├── figures/
│   └── result CSV files
├── REPORT.md
├── START_HERE.md
├── requirements.txt
├── run_project.sh
└── README.md
```

## Reproducing the project

See [`START_HERE.md`](START_HERE.md) for macOS and Linux setup instructions.

## Important limitation

The SNAP top-5,000 communities do not cover the full Amazon graph. Ground-truth Jaccard values therefore evaluate only the portion for which category labels are available and should not be interpreted as complete semantic validation of all detected communities.

## References

1. Stanford Network Analysis Project, Amazon product co-purchasing network and ground-truth communities: https://snap.stanford.edu/data/com-Amazon.html
2. J. Yang and J. Leskovec, *Defining and Evaluating Network Communities based on Ground-truth*, ICDM, 2012.
3. GraphFrames documentation: https://graphframes.io/
