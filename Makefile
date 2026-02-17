# =============================================================================
# Project 7: Apache Spark — Batch Processing at Scale
# =============================================================================

.PHONY: up down restart status logs submit notebook clean help

# -----------------------------------------------------------------------------
# Cluster Management
# -----------------------------------------------------------------------------

up:  ## Start the Spark cluster
	docker compose up -d
	@echo "============================================"
	@echo "Spark Master UI:  http://localhost:8080"
	@echo "Worker 1 UI:      http://localhost:8081"
	@echo "Worker 2 UI:      http://localhost:8082"
	@echo "Jupyter Lab:      http://localhost:8888"
	@echo "============================================"

down:  ## Stop the Spark cluster
	docker compose down

restart:  ## Restart the Spark cluster
	docker compose down
	docker compose up -d

status:  ## Show container status
	docker compose ps

logs:  ## Show logs (use: make logs s=spark-master)
	docker compose logs -f $(if $(s),$(s),)

# -----------------------------------------------------------------------------
# Spark Jobs
# -----------------------------------------------------------------------------

submit:  ## Submit a PySpark job (use: make submit job=01_exploration)
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		/opt/spark/jobs/$(job).py

# -----------------------------------------------------------------------------
# Jupyter
# -----------------------------------------------------------------------------

notebook:  ## Show Jupyter token/URL
	docker exec spark-jupyter jupyter server list

# -----------------------------------------------------------------------------
# Data
# -----------------------------------------------------------------------------

download:  ## Download NYC Taxi data
	python scripts/download_data.py

# -----------------------------------------------------------------------------
# Cleanup
# -----------------------------------------------------------------------------

clean:  ## Remove output data and Spark logs
	if exist data\output rd /s /q data\output
	mkdir data\output
	@echo "Output data cleaned."

clean-all: down  ## Stop cluster and remove all data
	if exist data\raw rd /s /q data\raw
	if exist data\output rd /s /q data\output
	mkdir data\raw
	mkdir data\output
	@echo "All data cleaned."

# -----------------------------------------------------------------------------
# Help
# -----------------------------------------------------------------------------

help:  ## Show this help message
	@echo Available targets:
	@echo   make up          - Start the Spark cluster
	@echo   make down        - Stop the Spark cluster
	@echo   make restart     - Restart the cluster
	@echo   make status      - Show container status
	@echo   make logs        - Show all logs (make logs s=spark-master)
	@echo   make submit      - Submit a job (make submit job=01_exploration)
	@echo   make notebook    - Show Jupyter URL/token
	@echo   make download    - Download NYC Taxi data
	@echo   make clean       - Remove output data
	@echo   make clean-all   - Stop cluster + remove all data
	@echo   make help        - Show this message