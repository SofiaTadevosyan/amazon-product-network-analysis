# Distributed Graph Mining of Amazon Product Co-Purchasing Patterns

**Student:** Sofya Tadevosyan  
**Course:** Graph Mining and Models for Big Data

## 1. Research problem

Amazon products form a large relational network because products that are frequently purchased together are connected. The project studies structural importance, dense regions, community structure and cross-community connectivity in this network while evaluating whether graph-derived communities agree with the product-category communities supplied by SNAP.

The main questions are: which products are structurally important, which products lie in the densest graph core, how well detected communities agree with available category ground truth, which products connect communities, and how k-core computation behaves as graph size grows.

## 2. Dataset and graph representation

The SNAP Amazon co-purchasing graph contains **334,863 product vertices** and **925,872 undirected edges**. A vertex is a product identifier and an edge represents a co-purchase relation. The resulting model is homogeneous, undirected and unweighted.

SNAP also provides the top 5,000 product-category communities. Parsing this file yields **67,462 category memberships** and **16,716 unique covered products**. This corresponds to roughly **4.99%** of all graph vertices, which is important when interpreting external community validation.

## 3. Distributed implementation

The implementation uses **PySpark 3.5.7** and **GraphFrames 0.12.3**. Spark DataFrames handle graph construction, aggregation, joins and partitioned computation. GraphFrames provides PageRank, Label Propagation and distributed k-core functionality.

The project runs in Spark local mode. This uses Spark's distributed execution model on one machine rather than a physical multi-node cluster, so the scalability experiment evaluates graph-size behavior and local distributed processing rather than cluster scaling.

The pipeline is:

1. construct product vertices, co-purchase edges and category memberships;
2. compute degree and PageRank;
3. compute k-core values;
4. detect communities with Label Propagation;
5. compare detected communities with supplied categories using Jaccard overlap;
6. measure cross-community bridge products;
7. benchmark k-core on graph samples;
8. generate figures and CSV outputs.

## 4. Centrality: degree and PageRank

Degree measures the number of direct co-purchase neighbors, while PageRank captures global influence by weighting connections through structurally important neighbors.

The highest-ranked product is **548091**, with degree **549** and PageRank **123.2799**. The degree/PageRank Pearson correlation is **0.9649**, indicating that direct connectivity and PageRank are very strongly related in this graph. They are not identical, however: some products with lower degree obtain relatively high PageRank because of the structural importance of their neighbors.

![Top products by PageRank](results/figures/top_pagerank_products.png)

## 5. Dense structural backbone: k-core decomposition

K-core decomposition identifies maximal subgraphs in which every product has at least `k` neighbors within the same subgraph. It therefore captures dense embedding rather than only individual rank.

The maximum observed k-core is **6**, and **497 products** belong to this deepest core.

| k-core | Products |
| ---: | ---: |
| 6 | 497 |
| 5 | 57,002 |
| 4 | 111,509 |
| 3 | 86,465 |
| 2 | 50,419 |
| 1 | 28,971 |

Examples of high-PageRank products in the deepest core include product 394569 (degree 83, PageRank 12.1252) and product 183038 (degree 76, PageRank 10.1646). This illustrates that the deepest dense core is not simply the set of globally highest-degree products.

![K-core distribution](results/figures/kcore_distribution.png)

## 6. Community detection and category validation

Label Propagation detects **34,099 communities**. To obtain quantitative external validation, detected communities are compared with the supplied SNAP product-category communities using Jaccard similarity:

`J(A,B) = |A ∩ B| / |A ∪ B|`.

Only detected communities with at least 20 products are included in the aggregate comparison. This yields **216 evaluated communities**.

- mean best Jaccard overlap: **0.4838**
- size-weighted best Jaccard overlap: **0.4081**
- ground-truth product coverage: **0.0499**

Some individual matches are strong. For example, detected community 11915 overlaps category 1628 with Jaccard **0.8133**, while detected community 448 matches category 3146 with Jaccard **0.9434**. Other communities have weak matches, showing that network structure does not always reproduce the incomplete supplied category labels.

![Detected community sizes](results/figures/community_sizes.png)

![Community/category overlap](results/figures/community_category_overlap.png)

The low global ground-truth coverage is a major limitation: these Jaccard results describe only the subset of products covered by the supplied category communities, not the entire Amazon network.

## 7. Bridge products

A bridge product is measured by the number and ratio of its incident edges that connect different detected communities.

Across the whole graph, **434,691 of 925,872 edges** cross community boundaries, giving a cross-community ratio of **0.4695 (46.95%)**.

Product **548091** is the largest bridge by cross-community edge count: **498 of its 549** incident edges cross communities, a bridge ratio of **0.9071**. Product 199628 has 218 cross-community edges out of 230, giving an even higher ratio of **0.9478** among the leading high-volume bridges.

![Top bridge products](results/figures/bridge_products.png)

The high overall crossing ratio suggests that Amazon co-purchasing behavior is not composed of isolated category-like blocks. Many products connect purchasing patterns across detected communities.

## 8. Scalability evaluation

K-core decomposition is benchmarked at 20%, 40%, 60%, 80% and 100% of the graph.

| Fraction | Vertices | Edges | Max k-core | Runtime (s) |
| ---: | ---: | ---: | ---: | ---: |
| 20% | 203,894 | 184,911 | 3 | 13.460 |
| 40% | 280,156 | 369,786 | 4 | 13.327 |
| 60% | 312,934 | 555,068 | 5 | 13.448 |
| 80% | 327,617 | 740,354 | 5 | 21.456 |
| 100% | 334,863 | 925,872 | 6 | 18.873 |

![K-core scalability](results/figures/kcore_scalability.png)

Runtime is not monotonic. The 80% sample is slower than the full graph in this run, which is consistent with local Spark execution being affected by scheduling, partitioning, caching and JVM overhead. The experiment should therefore be interpreted as evidence that the same distributed pipeline remains practical on the complete graph, rather than as a claim of linear scaling.

## 9. Interpretation

The techniques reveal different aspects of network structure. Degree and PageRank identify globally influential products and are strongly correlated. K-core separates this notion from dense local embedding and finds a small deepest core. Label Propagation exposes many communities, but validation against external categories is only partial because SNAP's top-5,000 category file covers a small subset of graph vertices. Bridge analysis further shows that almost half of all edges cross detected communities, indicating substantial cross-community connectivity.

Together, the analyses demonstrate why multiple graph-mining methods are useful: no single centrality or clustering measure fully describes the co-purchasing network.

## 10. Limitations

- Product ids are available without product titles in the selected network files, so semantic interpretation of individual high-ranked products is limited.
- The supplied top-5,000 ground-truth communities cover only about 4.99% of graph vertices.
- Label Propagation can be sensitive to graph structure and may produce many small communities.
- The benchmark uses Spark local mode rather than a physical multi-node cluster.
- Runtime measurements are single local runs and can be affected by JVM and Spark scheduling overhead.

## 11. Conclusion

The project demonstrates a complete graph-mining workflow on a substantial real-world e-commerce network. Degree and PageRank reveal strongly connected influential products, while k-core decomposition identifies a distinct dense backbone with maximum core value 6 and 497 deepest-core products. Community detection produces 34,099 structural groups, and external Jaccard evaluation shows moderate average agreement for the evaluable subset, with several strong individual category matches. Bridge analysis shows that 46.95% of graph edges cross community boundaries, revealing substantial connectivity between groups. Finally, the k-core benchmark demonstrates processing of the full 334,863-vertex, 925,872-edge graph with Spark and GraphFrames while documenting the limitations of local-mode performance measurements.

## References

1. Stanford Network Analysis Project, Amazon product co-purchasing network and ground-truth communities: https://snap.stanford.edu/data/com-Amazon.html
2. J. Yang and J. Leskovec, “Defining and Evaluating Network Communities based on Ground-truth,” ICDM, 2012.
3. GraphFrames documentation: https://graphframes.io/
