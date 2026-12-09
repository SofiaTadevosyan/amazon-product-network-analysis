#!/usr/bin/env bash
set -euo pipefail

# find Java 17 automatically on macOS or common Linux installations
if [ -z "${JAVA_HOME:-}" ]; then
  if [ -x /usr/libexec/java_home ]; then
    export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
  elif [ -d /usr/lib/jvm/java-17-openjdk-amd64 ]; then
    export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
  fi
fi

python analysis/build_product_graph.py
python analysis/rank_products.py
python analysis/core_structure.py
python analysis/category_communities.py
python analysis/bridge_products.py
python analysis/scale_kcore.py
python analysis/make_figures.py
