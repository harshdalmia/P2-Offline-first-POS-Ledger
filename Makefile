.PHONY: up up-test down reset logs test dev-deps

up:            ## build and start Postgres, both replicas and nginx (real clock)
	docker compose up -d --build --wait

up-test:       ## same, with the shared test clock that tests and the harness move
	CLOCK_MODE=test docker compose up -d --build --wait

down:
	docker compose down

reset:         ## stop everything and delete the database volume
	docker compose down -v

logs:
	docker compose logs -f app1 app2

dev-deps:
	python -m pip install -r requirements-dev.txt

test:          ## run the test suite against a stack started with `make up-test`
	python -m pytest -q tests
