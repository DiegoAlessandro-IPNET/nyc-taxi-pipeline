MONTH ?=

.PHONY: install test run

install:
	python3 -m venv .venv
	.venv/bin/pip install -r requirements.txt

test:
	.venv/bin/pytest

run:
	.venv/bin/python -m pipeline $(if $(MONTH),--month $(MONTH),)
