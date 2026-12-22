.PHONY: up down tracer check test replay clean

up:            ## Start Elasticsearch and StarRocks
	docker compose up -d --wait

down:          ## Stop the stack (keeps data volumes)
	docker compose down

tracer: up     ## Ticket 01: one Batch end to end, writes out/tracer.json
	docker compose --profile batch build seatunnel
	uv run python -m pipeline_demo.tracer

check:         ## Check every Recording in out/
	uv run python -m pipeline_demo.checker out/*.json

test:          ## Run the tests
	uv run pytest -q

replay:        ## Serve the Replay at http://localhost:8000/replay/
	uv run python -m http.server 8000

clean:         ## Stop the stack and delete its data volumes
	docker compose down -v
