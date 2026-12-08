.PHONY: up up-test down reset logs test test-fast chaos harness dev-deps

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

test-fast:     ## everything except the tests that kill and freeze containers
	python -m pytest -q tests -m "not chaos"

chaos:         ## only the crash and stall tests
	python -m pytest -q tests -m chaos

harness:       ## full harness: 100,000 uploads, load at 50 reads/s, app1 killed mid-run, all invariants
	python -m harness
