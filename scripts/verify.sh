#!/bin/bash
set -e
cd "$(dirname "$0")/.."

source scripts/lib/checks.sh

uv run --locked --extra dev python -m pycodestyle --ignore=E501 meesee.py examples tests
uv run --locked --extra dev python -m pyflakes meesee.py examples tests
uv run --locked --extra dev bash -c 'source scripts/lib/checks.sh && check_complexity meesee.py examples/*.py examples/end_to_end_csv/*.py tests/*.py'
uv run --locked --extra dev coverage run --omit="*test*" -m unittest discover tests/ -p "*test*.py"
uv run --locked --extra dev coverage report -m
