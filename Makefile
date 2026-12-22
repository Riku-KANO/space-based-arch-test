.DEFAULT_GOAL := help
PYTHON ?= python3
STUDY ?= local

help:            ## show this list
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed -E 's/:[^#]*## /|/' | awk -F'|' '{printf "  make %-15s %s\n", $$1, $$2}'

up:              ## build and start both systems with Docker (A: localhost:28080, B: localhost:28081)
	docker compose up -d --build

verify:          ## check correctness on the running stack: duplicates, selling out, a killed PU (about a minute)
	$(PYTHON) e2e/verify.py

verify-all:      ## the same plus a graceful stop, a network partition and a database outage (about two minutes)
	$(PYTHON) e2e/verify.py all

down:            ## stop the stack and delete its data
	docker compose down -v

test: test-app test-bench test-manifests  ## everything that runs without the stack

test-app:        ## unit tests of the app (embedded Hazelcast, no Docker)
	cd app && ./gradlew --console=plain test

test-bench:      ## tests of the benchmark scripts; recomputes the published numbers (needs bench/requirements.txt)
	$(PYTHON) -m pytest -q bench/tests

test-manifests:  ## render every Kustomize overlay (needs kubectl)
	@for d in deploy/k8s/overlays/* deploy/monitoring/k3s deploy/monitoring/gke; do kubectl kustomize $$d > /dev/null && echo "ok $$d" || exit 1; done

analyze:         ## tables and charts from raw data: make analyze STUDY=local (or gke, gke-faults)
	mkdir -p results/runs/analysis/$(STUDY)
	$(PYTHON) bench/analysis/$(if $(filter local,$(STUDY)),local,gke).py results/$(STUDY) results/runs/analysis/$(STUDY)

.PHONY: help up verify verify-all down test test-app test-bench test-manifests analyze
