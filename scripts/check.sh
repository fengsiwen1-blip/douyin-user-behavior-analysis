#!/bin/sh
set -eu
export PYTHONPATH=src:.
python -m isort --check-only src scripts tests
python -m black --check src scripts tests
python -m flake8 src scripts tests
python -m pylint --persistent=no src scripts tests
python -m mypy src scripts tests
python -m pytest -q
