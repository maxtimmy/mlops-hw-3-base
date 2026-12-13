.PHONY: up health seed test eval eval-custom load down clean
PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
EVAL_GUARD = $(if $(filter 1,$(CONTRACT_ONLY)),,--require-llm)
up:
	docker compose up --build -d
health:
	curl --retry 15 --retry-all-errors --retry-delay 1 -fsS http://localhost:8000/health
seed:
	curl -fsS -X POST http://localhost:8000/admin/seed -H 'Authorization: Bearer $(or $(SEED_TOKEN),local-alice)'
test:
	$(PYTHON) -m pytest -q
eval:
	docker compose exec -T app python tools/evaluate.py --split eval --config $(or $(CONFIG),baseline) --repeats 2 $(EVAL_GUARD)
eval-custom:
	docker compose exec -T app python tools/evaluate.py --split custom --config $(or $(CONFIG),baseline) --repeats 2 $(EVAL_GUARD)
load:
	AGENT_CONFIG=$(or $(CONFIG),baseline) docker compose up -d --force-recreate app
	$(PYTHON) tools/load_test.py --config $(or $(CONFIG),baseline) --concurrency $(or $(CONCURRENCY),4) $(EVAL_GUARD)
down:
	docker compose down
clean:
	docker compose down -v
