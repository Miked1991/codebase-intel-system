"""Flask web interface for the Brownfield Cartographer codebase analysis system."""

import os
import sys
import json
import threading
import uuid
import tempfile
import shutil
from pathlib import Path
from datetime import datetime
from flask import Flask, render_template, request, jsonify, send_from_directory

# Add src to path
sys.path.insert(0, str(Path(__file__).parent))

from src.orchestrator import Orchestrator

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY", "dev-secret-key-change-in-production")

# In-memory storage for analysis jobs
jobs = {}


class AnalysisJob:
    """Tracks the state of an analysis job."""

    def __init__(self, job_id: str, repo_url: str):
        self.job_id = job_id
        self.repo_url = repo_url
        self.status = "pending"  # pending, cloning, analyzing, completed, error
        self.progress = 0
        self.message = "Initializing..."
        self.created_at = datetime.now().isoformat()
        self.completed_at = None
        self.error = None
        self.results = None
        self.repo_path = None
        self.temp_dir = None
        self.thread = None

    def to_dict(self):
        return {
            "job_id": self.job_id,
            "repo_url": self.repo_url,
            "status": self.status,
            "progress": self.progress,
            "message": self.message,
            "created_at": self.created_at,
            "completed_at": self.completed_at,
            "error": self.error,
            "results": self.results,
        }


def run_analysis_job(job: AnalysisJob):
    """Run the analysis pipeline in a background thread."""
    try:
        job.status = "cloning"
        job.progress = 5
        job.message = "Cloning repository..."

        # Clone the repository to a temp directory
        temp_dir = tempfile.mkdtemp(prefix="cartographer_")
        job.temp_dir = temp_dir

        import subprocess
        result = subprocess.run(
            ["git", "clone", job.repo_url, temp_dir],
            capture_output=True,
            text=True,
            timeout=300,
        )
        if result.returncode != 0:
            job.status = "error"
            job.error = f"Failed to clone repository: {result.stderr}"
            return

        job.repo_path = temp_dir

        job.status = "analyzing"
        job.progress = 20
        job.message = "Running codebase analysis pipeline..."

        # Custom orchestrator that reports progress
        class ProgressOrchestrator(Orchestrator):
            def __init__(self, repo_path, output_dir, job):
                super().__init__(repo_path, output_dir)
                self.job = job

            def _print_summary(self):
                self.job.progress = 90
                self.job.message = "Finalizing analysis..."

        orchestrator = ProgressOrchestrator(temp_dir, ".cartography", job)

        # Phase 1: Surveyor
        job.progress = 25
        job.message = "Phase 1: Surveyor - Static Structure Analysis"
        surveyor = orchestrator.surveyor = __import__(
            "src.agents.surveyor", fromlist=["SurveyorAgent"]
        ).SurveyorAgent(temp_dir)
        modules, import_graph = surveyor.analyze()
        for module in modules.values():
            orchestrator.kg_manager.add_module(module)

        job.progress = 40
        job.message = "Phase 2: Hydrologist - Data Lineage Analysis"
        hydrologist = orchestrator.hydrologist = __import__(
            "src.agents.hydrologist", fromlist=["HydrologistAgent"]
        ).HydrologistAgent(temp_dir)
        lineage_graph = hydrologist.analyze()
        for dataset in hydrologist.datasets.values():
            orchestrator.kg_manager.add_dataset(dataset)
        for trans in hydrologist.transformations.values():
            orchestrator.kg_manager.add_transformation(trans)

        job.progress = 55
        job.message = "Phase 3: Semanticist - LLM Semantic Analysis"
        nvidia_key = os.getenv("NVIDIA_API_KEY")
        semanticist = orchestrator.semanticist = __import__(
            "src.agents.semanticist", fromlist=["SemanticistAgent"]
        ).SemanticistAgent(temp_dir, nvidia_key)
        if nvidia_key:
            modules = semanticist.analyze(modules)
            day_one_answers = semanticist.answer_day_one_questions(
                modules, lineage_graph
            )
        else:
            day_one_answers = {}

        job.progress = 75
        job.message = "Phase 4: Archivist - Living Documentation"
        archivist = orchestrator.archivist = __import__(
            "src.agents.archivist", fromlist=["ArchivistAgent"]
        ).ArchivistAgent(temp_dir, ".cartography")
        archivist.archive(
            orchestrator.kg_manager.model,
            lineage_graph,
            day_one_answers,
        )

        orchestrator.navigator = __import__(
            "src.agents.navigator", fromlist=["NavigatorAgent"]
        ).NavigatorAgent(
            orchestrator.kg_manager.model,
            lineage_graph,
            orchestrator.surveyor,
            orchestrator.hydrologist,
            orchestrator.semanticist,
        )

        orchestrator._save_state()

        # Collect results
        cartography_dir = Path(temp_dir) / ".cartography"
        results = {
            "summary": {
                "modules_analyzed": len(orchestrator.kg_manager.model.modules),
                "datasets_found": len(orchestrator.kg_manager.model.datasets),
                "transformations": len(orchestrator.kg_manager.model.transformations),
                "purpose_statements": len(semanticist.purpose_cache)
                if semanticist.purpose_cache
                else 0,
                "doc_drift_flags": len(semanticist.doc_drift_flags)
                if semanticist.doc_drift_flags
                else 0,
            },
            "day_one_answers": day_one_answers,
            "artifacts": {},
        }

        # Read artifact files
        for artifact_name in [
            "CODEBASE.md",
            "onboarding_brief.md",
            "module_graph.json",
            "lineage_graph.json",
            "orchestrator_state.json",
        ]:
            artifact_path = cartography_dir / artifact_name
            if artifact_path.exists():
                if artifact_name.endswith(".json"):
                    with open(artifact_path, "r", encoding="utf-8") as f:
                        results["artifacts"][artifact_name] = json.load(f)
                else:
                    with open(artifact_path, "r", encoding="utf-8") as f:
                        results["artifacts"][artifact_name] = f.read()

        job.results = results
        job.status = "completed"
        job.progress = 100
        job.message = "Analysis complete!"
        job.completed_at = datetime.now().isoformat()

    except Exception as e:
        job.status = "error"
        job.error = str(e)
        job.message = f"Error: {str(e)}"
    finally:
        # Clean up temp directory
        if job.temp_dir and os.path.exists(job.temp_dir):
            try:
                shutil.rmtree(job.temp_dir, ignore_errors=True)
            except Exception:
                pass


@app.route("/")
def index():
    """Main page with input form and results display."""
    return render_template("index.html")


@app.route("/api/analyze", methods=["POST"])
def analyze():
    """Start a new analysis job."""
    data = request.get_json()
    repo_url = data.get("repo_url", "").strip()

    if not repo_url:
        return jsonify({"error": "Repository URL is required"}), 400

    # Validate GitHub URL
    if not repo_url.startswith("https://github.com/"):
        return jsonify({"error": "Please provide a valid GitHub repository URL"}), 400

    job_id = str(uuid.uuid4())
    job = AnalysisJob(job_id, repo_url)
    jobs[job_id] = job

    job.thread = threading.Thread(target=run_analysis_job, args=(job,), daemon=True)
    job.thread.start()

    return jsonify({"job_id": job_id, "status": "pending"})


@app.route("/api/status/<job_id>")
def status(job_id):
    """Get the status of an analysis job."""
    job = jobs.get(job_id)
    if not job:
        return jsonify({"error": "Job not found"}), 404
    return jsonify(job.to_dict())


@app.route("/api/results/<job_id>")
def results(job_id):
    """Get the results of a completed analysis job."""
    job = jobs.get(job_id)
    if not job:
        return jsonify({"error": "Job not found"}), 404
    if job.status != "completed":
        return jsonify({"error": "Analysis not yet completed"}), 400
    return jsonify(job.results)


@app.route("/api/artifact/<job_id>/<filename>")
def artifact(job_id, filename):
    """Serve a specific artifact file."""
    job = jobs.get(job_id)
    if not job:
        return jsonify({"error": "Job not found"}), 404
    if job.results and filename in job.results.get("artifacts", {}):
        return jsonify(job.results["artifacts"][filename])
    return jsonify({"error": "Artifact not found"}), 404


if __name__ == "__main__":
    app.run(debug=True, host="0.0.0.0", port=5000)
