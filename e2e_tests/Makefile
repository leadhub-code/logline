.DEFAULT_GOAL := check

check: lint test

test:
	uv run pytest -v --tb=native -p no:logging $(pytest_args) tests

lint:
	uv run ruff check .

.PHONY: check test lint
