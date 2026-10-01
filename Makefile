# One-line entrypoints. Everything also works without make (see README).
.PHONY: install test catalog pipeline airflow-up airflow-trigger airflow-down dashboard clean

install:            ## local venv with pipeline + dbt + dashboard + tests
	python -m venv .venv && .venv/bin/pip install -e ".[dbt,dashboard,dev]"

test:               ## unit tests (no Databricks needed)
	.venv/bin/pytest -q

catalog:            ## regenerate form catalogs from the HTML tools
	.venv/bin/rtv-pipeline catalog

pipeline:           ## full run without Airflow: bronze -> silver -> gold -> tests -> report
	set -a && . ./.env && set +a && .venv/bin/rtv-pipeline all

airflow-up:         ## build and start Airflow (UI: http://localhost:8080)
	mkdir -p build reports airflow/logs
	cd airflow && docker compose up -d --build

airflow-trigger:    ## unpause + trigger the DAG from the CLI
	cd airflow && docker compose exec airflow-scheduler airflow dags unpause rtv_survey_pipeline
	cd airflow && docker compose exec airflow-scheduler airflow dags trigger rtv_survey_pipeline

airflow-down:
	cd airflow && docker compose down

dashboard:          ## Streamlit dashboard on the Gold tables
	set -a && . ./.env && set +a && .venv/bin/streamlit run dashboard/app.py

clean:
	rm -rf build dbt/target dbt/dbt_packages dbt/logs
