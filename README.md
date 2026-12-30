# Brownfield Cartographer

## Overview

The Brownfield Cartographer is a production-grade codebase intelligence system designed for Forward Deployed Engineers (FDEs) who need to rapidly understand unfamiliar codebases. It transforms "navigation blindness" into architectural clarity through automated static analysis, data lineage tracing, and LLM-powered semantic understanding.

## Installation

### Prerequisites

- Python 3.12 or higher
- Git
- NVIDIA API key for LLM features

### Quick Install

```bash
# Clone the repository
git clone https://github.com/yourusername/brownfield-cartographer.git
cd brownfield-cartographer

# Create virtual environment (recommended)
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -e .
```

### Using UV (Faster Installation)

```bash
# Install uv
pip install uv

# Install dependencies
uv pip install -e .
```

## Environment Setup (Optional - for LLM Features)

Create a `.env` file in the project root:

```bash
# Get your API key from https://build.nvidia.com
NVIDIA_API_KEY=nvapi_your_api_key_here

# Optional: Configure models
LLM_MODEL=nvidia/nemotron-3.5-super-vl-120b-a12b
EMBEDDING_MODEL=all-MiniLM-L6-v2
```

## Example Workflows

### 1. Full Analysis of a New Codebase

```bash
python -m src.cli analyze ~/projects/ol-data-platform -it
```

This will:

- Run complete analysis (Surveyor + Hydrologist agents)
- Save artifacts to `~/projects/ol-data-platform/.cartography/`
- Launch interactive shell for querying

### Expected Output

```
🚀 Brownfield Cartographer - Codebase Intelligence System
============================================================

📂 Repository: /Users/user/projects/ol-data-platform
📁 Output: .cartography
🔄 Mode: Full

------------------------------------------------------------
PHASE 1: Surveyor Agent - Static Structure Analysis
------------------------------------------------------------
🔍 Surveyor: Analyzing repository...
  Found 342 SQL files, 156 Python files, 89 YAML files
✅ Surveyor: Analyzed 587 files

------------------------------------------------------------
PHASE 2: Hydrologist Agent - Data Lineage Analysis
------------------------------------------------------------
💧 Hydrologist: Analyzing data lineage...
  Found 863 datasets
  Found 496 transformations
✅ Hydrologist: Lineage graph built

------------------------------------------------------------
PHASE 3: Semanticist Agent - LLM Semantic Analysis
------------------------------------------------------------
🧠 Semanticist: Analyzing module semantics
  Found 20929 Python modules to analyze
  Processing first 20 modules (limit set for development)...
✅ Semanticist: Generated 20 purpose statements
  API calls: 20, Errors: 0

------------------------------------------------------------
PHASE 4: Archivist Agent - Living Documentation
------------------------------------------------------------
📚 Archivist: Generating living documentation...
✅ Archivist: Artifacts saved to .cartography

============================================================
✅ ANALYSIS COMPLETE
============================================================

📊 Summary:
  • Modules analyzed: 21065
  • Datasets found: 385
  • Transformations: 1326
  • Purpose statements generated: 20
  • Documentation drift flags: 13

📁 Artifacts saved to: .cartography/
  • CODEBASE.md - Living architecture context
  • onboarding_brief.md - Day-One onboarding brief
  • module_graph.json - Module dependency graph
  • lineage_graph.json - Data lineage graph
  • cartography_trace.jsonl - Analysis audit log
```

## Models

| Component | Model |
|-----------|-------|
| LLM | `nvidia/nemotron-3.5-super-vl-120b-a12b` (via NVIDIA API) |
| Embeddings | `all-MiniLM-L6-v2` (local, via SentenceTransformer) |
