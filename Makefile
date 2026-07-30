.PHONY: help up down restart logs download lint test clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

up: ## Start full stack
	docker compose up -d --build
	@echo "✅ Stack is up. Airflow: http://localhost:8080 | Streamlit: http://localhost:8501"

down: ## Stop all services
	docker compose down

restart: ## Restart all services
	docker compose restart

logs: ## Tail all logs
	docker compose logs -f

download: ## Download NYC TLC data (2023)
	python data/download.py

lint: ## Run linter (ruff + black)
	ruff check . --fix
	black .

test: ## Run tests
	pytest tests/ -v

clean: ## Remove Python caches
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
