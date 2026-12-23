.PHONY: up down run drill check test replay clean superset metabase

VOLUME ?= published
LIVE   ?= 600

up:            ## Build and start the stack (Elasticsearch, StarRocks, SeaTunnel server, Postgres, Airflow, Superset, Metabase)
	docker compose up -d --build --wait

down:          ## Stop the stack (keeps data volumes)
	docker compose down

export PYTHONUNBUFFERED = 1

run:           ## A full Run: both pipelines, live Orders, Benchmark; publishes recordings/run.json if it passes
	uv run python -m pipeline_demo.run --kind run --volume $(VOLUME) --live-seconds $(LIVE) --publish

drill:         ## A Failure drill: one Batch crashes, two Late documents; publishes recordings/drill.json if it passes
	uv run python -m pipeline_demo.run --kind drill --volume $(VOLUME) --live-seconds $(LIVE) --publish

check:         ## Check every Recording in out/ and recordings/
	uv run python -m pipeline_demo.checker $(wildcard out/*.json recordings/*.json)

test:          ## Run the tests
	uv run pytest -q

superset:      ## Build Superset's dashboard on the Gold layer by hand (a Run does this itself): http://localhost:8088
	docker compose up -d --build --wait superset
	uv run python -m pipeline_demo.superset

metabase:      ## Build Metabase's dashboard on Postgres by hand (a Run does this itself): http://localhost:3000
	docker compose up -d --wait metabase
	uv run python -m pipeline_demo.metabase

replay:        ## Serve the Replay at http://localhost:8000/replay/
	uv run python -m http.server 8000

clean:         ## Stop the stack and delete its data volumes
	docker compose down -v

# --- Run machine on Azure (ticket 13, ADR 0008) -----------------------------
TF        = terraform -chdir=infra/azure
TF_VARS   = -var subscription_id=$$(az account show --query id -o tsv) \
            -var allowed_ssh_cidr=$$(curl -fsS https://api.ipify.org)/32
VM_RG     = pipeline-demo
VM_NAME   = pipeline-demo-vm

.PHONY: vm-init vm-plan vm-apply vm-start vm-stop vm-status vm-sync vm-ssh vm-fetch vm-destroy
VM_IP     = $$($(TF) output -raw public_ip)
VM_EXCLUDES = --exclude .git --exclude .venv --exclude .scratch --exclude CLAUDE.md --exclude docs/agents \
            --exclude 'infra/azure/.terraform' --exclude 'infra/azure/*.tfstate*' --exclude 'infra/azure/tfplan' --exclude out --exclude recordings

vm-init:       ## Download the Terraform provider
	$(TF) init

vm-plan:       ## Show what Terraform would create or change
	$(TF) plan $(TF_VARS) -out=tfplan

vm-apply:      ## Apply the saved plan from vm-plan
	$(TF) apply tfplan

vm-start:      ## Start the VM (billing starts)
	az vm start -g $(VM_RG) -n $(VM_NAME) -o none && echo started

vm-stop:       ## Stop and deallocate the VM (billing for compute stops)
	az vm deallocate -g $(VM_RG) -n $(VM_NAME) -o none && echo deallocated

vm-status:     ## Show whether the VM is running
	az vm get-instance-view -g $(VM_RG) -n $(VM_NAME) --query "instanceView.statuses[1].displayStatus" -o tsv

vm-sync:       ## Copy the repo to the VM (local-only files excluded)
	rsync -az --delete $(VM_EXCLUDES) ./ azureuser@$(VM_IP):pipeline/

vm-ssh:        ## Open a shell on the VM in the repo folder
	ssh -t azureuser@$(VM_IP) 'cd pipeline && exec bash -l'

vm-fetch:      ## Copy Recordings from the VM into out/ and published ones into recordings/
	mkdir -p out recordings && rsync -az azureuser@$(VM_IP):pipeline/out/ out/
	ssh azureuser@$(VM_IP) 'test -d pipeline/recordings' && rsync -az azureuser@$(VM_IP):pipeline/recordings/ recordings/ || true

vm-destroy:    ## Delete everything on Azure (all charges stop)
	$(TF) destroy $(TF_VARS)
