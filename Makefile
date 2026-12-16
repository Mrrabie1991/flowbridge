.PHONY: install test lint format demo docker clean

install:        ## install in editable mode with dev tools
	pip install -e ".[dev]"

test:           ## run the test suite with coverage
	pytest --cov=flowbridge --cov-report=term-missing

lint:           ## static checks
	ruff check src tests examples
	ruff format --check src tests examples

format:
	ruff format src tests examples
	ruff check --fix src tests examples

demo:           ## run both demo pipelines and open the report
	cd examples/demo && flowbridge run orders_pipeline.yml && flowbridge run daily_summary.yml
	@echo "Report: examples/demo/output/reports/latest.html"

docker:
	docker build -t flowbridge:latest .

clean:
	rm -rf examples/demo/output .pytest_cache .ruff_cache .coverage build dist *.egg-info
