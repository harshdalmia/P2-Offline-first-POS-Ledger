.PHONY: up down reset logs test dev-deps

up:            ## build and start Postgres, both replicas and nginx
	docker compose up -d --build --wait

down:
	docker compose down

reset:         ## stop everything and delete the database volume
	docker compose down -v

logs:
	docker compose logs -f app1 app2

dev-deps:
	python -m pip install -r requirements-dev.txt

test:          ## run the test suite against the running stack
	python -m pytest -q tests
