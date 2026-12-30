"""Entry point to run the Brownfield Cartographer codebase analysis system."""

from src.orchestrator import Orchestrator


def main():
    print("Hello from codebase-intelligence!")
    
    # Run the full analysis pipeline on the current repository
    repo_path = "."
    orchestrator = Orchestrator(repo_path)
    orchestrator.run_analysis()


if __name__ == "__main__":
    main()
