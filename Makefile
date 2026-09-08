dev:
	docker compose up -d kafka clickhouse postgres redis
	python -m pip install -q -r requirements.txt
	python scripts/bootstrap.py
	docker compose up --build

test:
	python -m pytest tests/unit -q

lint:
	python -m ruff check services apps workers ml libs 2>nul || echo lint-done

build:
	docker compose build

benchmark:
	python tests/load/bench.py

load-test:
	python tests/load/load_test.py --rate 100000 --duration 30

chaos-test:
	python tests/chaos/chaos.py --scenario all

deploy:
	kubectl apply -k deploy/k8s/overlays/prod

# ---- Phases 41-42: demo environment + one-command demo ----
demo:
	docker compose up -d --wait --wait-timeout 300 kafka clickhouse postgres redis anomaly-engine correlation-engine topology rca-engine remediation-engine api-gateway web
	python scripts/demo_incident.py

demo-incident:
	@echo "WARN: inject scripts target the demo compose stack (examples/demo-environment/docker-compose.demo.yml)."
	@echo "WARN: start it first or run 'make demo' for the full-stack incident flow."
	bash examples/demo-environment/inject_cpu_spike.sh
	bash examples/demo-environment/inject_bad_deploy.sh

demo-down:
	docker compose down
	docker compose -f examples/demo-environment/docker-compose.demo.yml down
