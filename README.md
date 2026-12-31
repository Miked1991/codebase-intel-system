# Brownfield Cartographer

**Codebase Intelligence System** — automated static analysis, data lineage tracing, and LLM-powered semantic understanding for unfamiliar or legacy codebases.

Brownfield Cartographer helps Forward Deployed Engineers (FDEs), platform teams, and architects rapidly understand complex repositories. It maps module structure, traces data flow from source to sink, generates living documentation (CODEBASE.md + onboarding briefs), and exposes both a CLI and a web UI for exploring results.

---

## Table of Contents

1. [Features](#features)
2. [Architecture](#architecture)
3. [Installation](#installation)
4. [Environment Setup](#environment-setup)
5. [Usage — CLI](#usage---cli)
6. [Usage — Web UI](#usage---web-ui)
7. [Artifacts](#artifacts)
8. [Web UI Reference](#web-ui-reference)
9. [Configuration](#configuration)
10. [Project Structure](#project-structure)
11. [Contributing](#contributing)
12. [License](#license)

---

## Features

| Capability | Description |
|------------|-------------|
| **Surveyor** | Static structure analysis — modules, imports, languages, complexity, change velocity, dead-code candidates |
| **Hydrologist** | Data lineage analysis — datasets, transformations, source/sink detection, column-level SQL lineage |
| **Semanticist** | LLM-powered semantic analysis — purpose statements, doc-drift flags, day-one questions |
| **Archivist** | Living documentation — CODEBASE.md, onboarding brief, module & lineage graph exports |
| **Navigator** | Natural-language query interface over the knowledge graph |
| **CLI** | Interactive shell for exploring modules, lineage, blast radius, and critical path |
| **Web UI** | Flask-based browser interface with job progress, summary stats, and graph visualizations |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      Web UI (Flask)                         │
│  /api/analyze  /api/status  /api/results  /api/artifact     │
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────┐
│                    Orchestrator (pipeline)                  │
│  Surveyor → Hydrologist → Semanticist → Archivist → Navigator│
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────┐
│                      Knowledge Graph                        │
│  Modules ◄──► Datasets ◄──► Transformations                 │
└─────────────────────────────────────────────────────────────┘
                              │
                    .cartography/  (artifacts)
```

Agents:
- **SurveyorAgent** — static structure (modules, imports, complexity, velocity)
- **HydrologistAgent** — data lineage (datasets, transformations, sources/sinks)
- **SemanticistAgent** — LLM semantics (purpose statements, doc drift)
- **ArchivistAgent** — living docs (CODEBASE.md, onboarding, graph JSONs)
- **NavigatorAgent** — natural-language graph queries

---

## Installation

### Prerequisites

- Python 3.12+
- Git
- [uv](https://github.com/astral-sh/uv) (recommended) or pip
- NVIDIA API key (optional, required for LLM semantic features)

### Quick Install

```bash
# Clone the repository
git clone https://github.com/Miked1991/codebase-intel-system.git
cd codebase-intel-system

# Create and activate a virtual environment
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

# Install dependencies with uv (recommended)
uv pip install -e .

# Or with pip
pip install -e .
```

---

## Environment Setup

Create a `.env` file in the project root:

```bash
# Required for LLM semantic features (Semanticist agent)
NVIDIA_API_KEY=nvapi_your_api_key_here

# Optional model overrides
LLM_MODEL=nvidia/nemotron-3.5-super-vl-120b-a12b
EMBEDDING_MODEL=all-MiniLM-L6-v2
```

Get your NVIDIA API key from [build.nvidia.com](https://build.nvidia.com). Without a key, semantic analysis (Phase 3) is skipped and the pipeline runs static analysis only.

---

## Usage — CLI

### Analyze a local repository

```bash
python -m src.cli analyze /path/to/repo -o .cartography
```

Options:
- `-o, --output-dir` — output directory (default: `.cartography`)
- `-i, --incremental` — skip unchanged files
- `-it, --interactive` — launch interactive shell after analysis

### Clone and analyze a GitHub repository

```bash
python -m src.cli clone-and-analyze https://github.com/owner/repo -b main -o .cartography
```

### Query an existing analysis

```bash
python -m src.cli query -r /path/to/repo -q "What are the critical path modules?"
```

Without `-q`, starts the interactive shell.

### Interactive shell commands

| Command | Purpose |
|---------|---------|
| `analyze <path>` | Run analysis on a repo |
| `status` | Show analysis status |
| `stats` | Show module/dataset/transformation counts |
| `explain <module>` | Show module purpose and details |
| `trace <dataset>` | Trace data lineage |
| `blast-radius <module>` | Assess change impact |
| `sources` / `sinks` | List data sources and sinks |
| `critical` | List critical-path modules |
| `domains` | List domain clusters |
| `graph` / `visualize` | Export and open graph visualization |
| `help` | Show all commands |
| `exit` | Quit the shell |

---

## Usage — Web UI

Start the Flask development server:

```bash
python app.py
```

Then open <http://localhost:5000>.

### Web workflow

1. Paste a public GitHub repository URL
2. Click **Analyze Repository** — the pipeline runs in a background thread
3. Watch progress through the 5 steps (Clone → Survey → Lineage → Semantic → Archive)
4. When complete, explore:
   - **Summary** — module, dataset, transformation, and purpose-statement counts
   - **Day-One Questions** — LLM-generated answers about the codebase
   - **CODEBASE.md** — living architecture context (rendered as plain text)
   - **Onboarding Brief** — day-one onboarding guide (plain text)
   - **Module Graph** — interactive module dependency graph (Mermaid) + JSON download
   - **Lineage Graph** — interactive data lineage graph (Mermaid) + JSON download

### API endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/analyze` | POST | Start a new analysis job (`{"repo_url": "..."}`) |
| `/api/status/<job_id>` | GET | Get job status and progress |
| `/api/results/<job_id>` | GET | Get completed analysis results |
| `/api/artifact/<job_id>/<filename>` | GET | Serve a specific artifact file |

---

## Artifacts

All artifacts are written to `<output_dir>/.cartography/` (default `.cartography/`):

| File | Format | Description |
|------|--------|-------------|
| `CODEBASE.md` | Markdown | Living architecture context — overview, critical path, debt, velocity, purpose index |
| `onboarding_brief.md` | Markdown | Day-one onboarding guide for new engineers |
| `module_graph.json` | JSON | Module dependency graph (nodes + edges) |
| `lineage_graph.json` | JSON | Data lineage graph (datasets, transformations, edges) |
| `orchestrator_state.json` | JSON | Pipeline state — analysis time, last commit, repo path |
| `knowledge_graph.json` | JSON | Serialized knowledge graph |
| `cartography_trace.jsonl` | JSONL | Analysis audit / trace log |

The web UI renders CODEBASE.md and onboarding_brief.md as plain text, and renders module_graph.json and lineage_graph.json as interactive Mermaid diagrams with optional JSON download.

---

## Configuration

| Variable | Required | Description |
|----------|----------|-------------|
| `NVIDIA_API_KEY` | No | NVIDIA API key for LLM semantic analysis |
| `LLM_MODEL` | No | LLM model name (default: `nvidia/nemotron-3.5-super-vl-120b-a12b`) |
| `EMBEDDING_MODEL` | No | Embedding model (default: `all-MiniLM-L6-v2`) |
| `FLASK_SECRET_KEY` | No | Flask session secret (default: `dev-secret-key-change-in-production`) |

---

## Project Structure

```
codebase-intel-system/
├── app.py                      # Flask web application
├── main.py                     # CLI entry point
├── pyproject.toml              # Project metadata & dependencies
├── requirements.txt            # Pinned dependencies
├── README.md                   # This file
├── .env                        # Environment variables (local, not committed)
├── .cartography/               # Analysis output directory (generated)
├── src/
│   ├── cli.py                  # Click-based CLI + interactive shell
│   ├── orchestrator.py         # Multi-agent pipeline orchestrator
│   ├── agents/
│   │   ├── surveyor.py         # Static structure analysis
│   │   ├── hydrologist.py      # Data lineage analysis
│   │   ├── semanticist.py      # LLM semantic analysis
│   │   ├── archivist.py        # Living documentation
│   │   └── navigator.py        # Natural-language graph queries
│   ├── analyzers/
│   │   ├── git_analyzer.py     # Git history & change velocity
│   │   ├── sql_lineage.py      # SQL column-level lineage
│   │   ├── dag_config_parser.py # Airflow/dbt/Dagster/Prefect DAG parsing
│   │   └── tree_sitter_analyzer.py # Multi-language static analysis
│   ├── graph/
│   │   └── knowledge_graph.py  # Knowledge graph management
│   ├── models/
│   │   ├── nodes.py            # ModuleNode, DatasetNode, etc.
│   │   ├── edges.py            # Graph edge definitions
│   │   └── graph.py            # Graph model
│   └── utils/
│       ├── context_window.py   # LLM context window management
│       └── language_router.py  # Language-specific analysis routing
├── templates/
│   └── index.html              # Web UI template
├── static/
│   ├── css/                    # Stylesheets
│   └── js/                     # JavaScript
└── tests/
    ├── test_surveyor.py
    ├── test_hydrologist.py
    └── test_semanticist.py
```

---

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/your-feature`)
3. Commit your changes (`git commit -m "feat: ..."`)
4. Push to the branch (`git push origin feature/your-feature`)
5. Open a Pull Request

---

## License

MIT License. See [LICENSE](LICENSE) for details.
