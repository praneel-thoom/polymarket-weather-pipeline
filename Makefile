PYTHON ?= python3
VENV := .venv
BIN := $(VENV)/bin
DBT := cd weather_markets && ../$(BIN)/dbt

.PHONY: setup build test dashboard

setup:
	$(PYTHON) -m venv $(VENV)
	$(BIN)/pip install --upgrade pip
	$(BIN)/pip install -r requirements.txt

build:
	$(DBT) build --profiles-dir .

test:
	$(BIN)/ruff check .
	$(BIN)/pytest -q
	$(DBT) test --profiles-dir .

dashboard:
	$(BIN)/streamlit run src/dashboard.py
