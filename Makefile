.PHONY: install test lint dashboard paper-loop stream-check import-legacy clean

install:
	uv sync --extra dev

test:
	uv run pytest

lint:
	uv run ruff check src tests scripts

dashboard:
	uv run python scripts/run_dashboard.py

paper-loop:
	uv run python scripts/run_paper_loop.py --seconds 120

stream-check:
	uv run python scripts/run_stream_check.py --seconds 120

clean:
	rm -rf .pytest_cache .ruff_cache dist build
	find . -type d -name "__pycache__" -exec rm -rf {} +
