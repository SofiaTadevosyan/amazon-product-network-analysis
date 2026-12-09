# Start here

Run all commands from the repository root.

## 1. Requirements

- Python 3.12 recommended
- Java 17
- internet connection for the first GraphFrames dependency resolution and dataset download

### macOS

```bash
brew install python@3.12
brew install --cask temurin@17
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
```

### Ubuntu/Linux

```bash
sudo apt install python3 python3-venv openjdk-17-jdk
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
```

## 2. Python environment

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

## 3. Download SNAP data

```bash
./setup/download_amazon.sh
```

The raw data is intentionally not stored in GitHub.

## 4. Run step by step

```bash
python analysis/build_product_graph.py
python analysis/rank_products.py
python analysis/core_structure.py
python analysis/category_communities.py
python analysis/bridge_products.py
python analysis/scale_kcore.py
python analysis/make_figures.py
```

Or, after setup:

```bash
./run_project.sh
```

Generated CSV files and figures are written to `results/`.
