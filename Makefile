.PHONY: up down tracer incremental check test replay clean

VOLUME ?= test
LIVE   ?= 600

up:            ## Build and start the stack (Elasticsearch, StarRocks, SeaTunnel server, Postgres, Airflow)
	docker compose up -d --build --wait

down:          ## Stop the stack (keeps data volumes)
	docker compose down

tracer: up     ## Ticket 01: one Batch end to end, writes out/tracer.json (pause the Batch DAG first)
	uv run python -m pipeline_demo.tracer

incremental: up   ## Tickets 03/04: history + scheduled Batches + live Orders, writes out/incremental-$(VOLUME).json
	uv run python -m pipeline_demo.incremental --volume $(VOLUME) --live-seconds $(LIVE)

check:         ## Check every Recording in out/
	uv run python -m pipeline_demo.checker out/*.json

test:          ## Run the tests
	uv run pytest -q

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
            --exclude 'infra/azure/.terraform' --exclude 'infra/azure/*.tfstate*' --exclude 'infra/azure/tfplan' --exclude out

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

vm-fetch:      ## Copy Recordings from the VM into out/
	mkdir -p out && rsync -az azureuser@$(VM_IP):pipeline/out/ out/

vm-destroy:    ## Delete everything on Azure (all charges stop)
	$(TF) destroy $(TF_VARS)
