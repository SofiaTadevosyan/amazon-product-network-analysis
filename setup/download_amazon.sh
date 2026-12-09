#!/usr/bin/env bash
set -euo pipefail

mkdir -p data

GRAPH_URL="https://snap.stanford.edu/data/bigdata/communities/com-amazon.ungraph.txt.gz"
COMMUNITY_URL="https://snap.stanford.edu/data/bigdata/communities/com-amazon.top5000.cmty.txt.gz"

if command -v curl >/dev/null 2>&1; then
  curl -L "$GRAPH_URL" -o data/com-amazon.ungraph.txt.gz
  curl -L "$COMMUNITY_URL" -o data/com-amazon.top5000.cmty.txt.gz
elif command -v wget >/dev/null 2>&1; then
  wget -O data/com-amazon.ungraph.txt.gz "$GRAPH_URL"
  wget -O data/com-amazon.top5000.cmty.txt.gz "$COMMUNITY_URL"
else
  echo "curl or wget is required to download the dataset." >&2
  exit 1
fi
