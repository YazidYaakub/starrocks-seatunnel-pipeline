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

# --- Run machine on Azure (ticket 13, ADR 0008) -----------------------------
TF        = terraform -chdir=infra/azure
TF_VARS   = -var subscription_id=$$(az account show --query id -o tsv) \
            -var allowed_ssh_cidr=$$(curl -fsS https://api.ipify.org)/32
VM_RG     = pipeline-demo
VM_NAME   = pipeline-demo-vm

.PHONY: vm-init vm-plan vm-apply vm-start vm-stop vm-status vm-context vm-destroy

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

vm-context:    ## Point a Docker context at the VM
	docker context create pipeline-demo --docker host=ssh://azureuser@$$($(TF) output -raw public_ip) 2>/dev/null || true
	@echo "use it with: docker context use pipeline-demo"

vm-destroy:    ## Delete everything on Azure (all charges stop)
	$(TF) destroy $(TF_VARS)
