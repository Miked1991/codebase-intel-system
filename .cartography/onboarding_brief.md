# 🚀 FDE Day-One Onboarding Brief

*Generated: 2026-12-30 08:59:02*

## 📋 The Five Critical Questions


### Question 1
1. **Primary data ingestion path**
   File-based ingestion of tabular data via `read_csv` and `read_parquet` from sources such as `file.csv`, `file.parquet`, and `path/to/your/myfile.parquet`. The pipeline is initiated by `main.py` and coordinated by `src\orchestrator.py`.
   *Evidence:* Data Lineage → Source datasets; `main.py` (initializes analysis orchestrator); `src\orchestrator.py` (coordinates the multi-agent analysis pipeline).


### Question 2
2. **3–5 most critical output datasets/endpoints**
   - `vae/config.json` and `text_encoder/config.json` (model configuration sinks)
   - `to_jsonable_python` (serialization sink)
   - The comprehensive knowledge graph produced by the orchestrator pipeline
   *Evidence:* Data Lineage → Sink datasets; `src\orchestrator.py` (builds a comprehensive knowledge graph for dependencies, data transformations, and code semantics).


### Question 3
3. **Blast radius if the most critical module fails**
   If `src\orchestrator.py` fails, the entire Brownfield Cartographer pipeline is affected: `main.py` cannot initialize analysis, `src\cli.py` loses its backend for dependency/lineage queries, and the surveyor, semanticist, and hydrologist agents cannot be coordinated. No knowledge graph or data-lineage outputs would be produced.
   *Evidence:* `main.py` (initializes the analysis orchestrator); `src\orchestrator.py` (coordinates the multi-agent pipeline); `tests\test_surveyor.py`, `tests\test_semanticist.py`, `tests\test_hydrologist.py` (validate the dependent agents).


### Question 4
4. **Business logic concentration vs. distribution**
   - **Concentrated:** `src\orchestrator.py` (pipeline orchestration) and `main.py` (system entry point).
   - **Distributed:** Agent-specific logic in `tests\test_hydrologist.py`, `tests\test_semanticist.py`, and `tests\test_surveyor.py` (tagged `core_business`); CLI/presentation logic in `src\cli.py` (tagged `analytics`).
   *Evidence:* Module domain tags (`core_business` in test files vs. `analytics` in `src\`); `src\orchestrator.py` description (coordinates surveyor, data lineage, and semantic analysis agents).


### Question 5
5. **What has changed most frequently in the last 90 days**
   Cannot be determined from the provided analysis. The Change Velocity section lists “Top changing files:” but contains no entries.
   *Evidence:* Change Velocity section is empty in the supplied codebase analysis.

## 🔍 Quick Start Commands

```bash
# Analyze the codebase
python -m src.cli analyze /path/to/repo

# Query the knowledge graph
python -m src.cli query
```

## 🗺️ Key Resources
- [CODEBASE.md](./CODEBASE.md) - Living architecture context
- [module_graph.json](./module_graph.json) - Module dependency graph
- [lineage_graph.json](./lineage_graph.json) - Data lineage graph
- [cartography_trace.jsonl](./cartography_trace.jsonl) - Analysis audit log