.PHONY: test lint build clean

PYTHON ?= python3

test:
	PYTHONPATH=src $(PYTHON) -m unittest discover -s tests -p 'test_*.py' -v

lint:
	ruff check src tests

build:
	$(PYTHON) -m build

clean:
	rm -rf dist build src/*.egg-info .pytest_cache
