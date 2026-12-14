.PHONY: install test lint demo fault-demo report airflow clean

export PYTHONPATH := src

install:
	pip install -r requirements-dev.txt

test:
	python -m pytest

lint:
	ruff check .

# Offline end-to-end run on synthetic data (no network needed)
demo:
	python -m aq_pipeline backfill --start 2026-12-01 --end 2026-12-07 --offline
	python -m aq_pipeline report

# Shows the quality gate blocking a bad load (exits non-zero on purpose)
fault-demo:
	python -m aq_pipeline run --date 2026-12-08 --offline --inject-fault

report:
	python -m aq_pipeline report

airflow:
	mkdir -p data
	echo "AIRFLOW_UID=$$(id -u)" > .env
	docker compose up

clean:
	rm -rf data .pytest_cache .ruff_cache
