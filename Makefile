# Define env variables
ENV ?= local
RUNTIME_ENVS = local feat1 dev staging prod
BUILD_ENV ?= local
BUILD_ENVS = local action deploy
IS_BUILD_ENV_VALID := $(filter $(BUILD_ENV), $(BUILD_ENVS))

# Docker
DOCKER_COMPOSE_FILE = containers/compose.$(BUILD_ENV).yml
DOCKER_COMPOSE = docker compose -f ${DOCKER_COMPOSE_FILE} --env-file=.env
TAG = $(shell git rev-parse --short HEAD)

# define directories
VENV_DIR = .venv
VENV_BIN = $(VENV_DIR)/bin
REQ_DIR = requirements
REQ_IN = $(REQ_DIR)/$(BUILD_ENV).in
REQ_TXT = $(REQ_DIR)/$(BUILD_ENV).txt
UV_INSTALL_SCRIPT = https://astral.sh/uv/install.sh

# Lambda
LAMBDA_DIR = lambda
LAMBDA_SRC = lambda/functions
LAMBDA_PYTHON = 3.13
LAMBDA_BUILD_DIR = dist/lambda/.build-$(FUNCTION)
LAMBDA_ZIP = dist/lambda/$(FUNCTION).zip
LAMBDA_FUNCTIONS = kafka-alerts

# Detect installed tools
IS_UV_INSTALLED := $(shell command -v uv || echo "")
IS_PIP_COMPILE_INSTALLED := $(shell command -v $(VENV_BIN)/pip-compile || echo "")


# The `ask` macro displays a prompt to the user, processes their input,
# and conditionally executes a command based on the response.
#
# Args:
#   1: The message to display to the user (e.g., a question).
#   2: The command to execute if the user responds with 'y' or 'Y'.
#   3: The message to display and exit if the user responds with 'n' or 'N'.
#
# Example usage:
#   $(call ask, "Installing dependency",echo "Installing dep..." && install,"Installation aborted.")
#
# Example output:
# > Installing dependency, are you sure? (y/n)
# > y
# > Installing dep...
#
# > Installing dependency, are you sure? (y/n)
# > n
# > Installation aborted
define ask
	echo "$(1) Are you sure? (y/n)"; \
	read choice; \
	if [ "$$choice" = "y" ] || [ "$$choice" = "Y" ]; then \
		$(2); \
	else \
		echo "$(3)"; \
		exit 0; \
	fi
endef

# Tasks
.PHONY: list_targets help init install_uv install install_hooks lock configure venv_dir venv check_env check_prod local_only install_deps start dev stop stop_all build restart reset hard_reset tail_logs temp_run test lint types run push build_deploy build_lambda clean prune rm_imgs

list_targets: ### Internal command used for getting a list of commands for .PHONY
	@awk '/^[a-zA-Z_\-]+:/ {sub(/:/, ""); printf "%s ", $$1} END {print ""}' $(MAKEFILE_LIST)

help:
	@echo "Usage:\n    make \033[36m<target>\033[0m"
	@awk ' \
	BEGIN { \
		group = ""; \
	} \
	/^[#] Group:/ { \
		group = substr($$0, index($$0,$$3)); \
		print "\n" group " Commands:"; \
	} \
	/^[a-zA-Z_-]+:.*## / && !/###/ { \
		target = $$1; \
		description = substr($$0, index($$0, "##") + 3); \
		gsub(":", "", target); \
		printf "  \033[36m%-15s\033[0m %s\n", target, description \
	} \
	' $(MAKEFILE_LIST)


# Group: Setup
init: install configure run ## Initialize the project, dependencies, and start the server

install_uv: ## Install 'uv' if needed (this will install it globally)
	@echo "Installing 'uv'...";
	@curl -LsSf $(UV_INSTALL_SCRIPT) | sh;

install: check_env venv ## Install dependencies from the lockfile for the specified ENV
	@if [ -z $(IS_UV_INSTALLED) ]; then \
		$(call ask,\
			"'uv' is not installed. Proceeding will install to the global system.",\
			$(MAKE) install_deps,\
			"Cannot proceed without 'uv'. Exiting."\
		); \
	else \
		$(MAKE) install_deps; \
	fi;
	@$(MAKE) install_hooks

install_hooks: ## Install 'pre-commit' git hooks, only for local.
	@if [ $(ENV) == local ]; then \
		echo "Installing pre-commit git hooks..."; \
		$(VENV_BIN)/pre-commit install; \
	else \
		echo "Not a git repository. Skipping pre-commit hooks installation."; \
	fi

lock: check_env venv ## Create or update the lockfile
	@echo "Updating lockfile...";
	@for env in $(BUILD_ENVS); do \
		in_file=$(REQ_DIR)/$$env.in; \
		out_file=$(REQ_DIR)/$$env.txt; \
		echo "Compiling $$in_file -> $$out_file"; \
		uv pip compile $$in_file -o $$out_file --quiet; \
	done

configure: ## Create a .env file for environment variables
	@echo "Creating .env file..."
	@$(VENV_BIN)/python scripts/create_env_file.py

venv_dir:	### Create the venv dir if it DNE
	@mkdir -p $(VENV_DIR)

venv: venv_dir ### Create venv within specified env
	@if [ ! -d $(VENV_BIN) ]; then \
		echo "Creating virtual environment."; \
		uv venv $(VENV_DIR) --python '>=3.12,<3.13'; \
	fi;

check_env: ### Check if the passed in ENV is valid
	@if [ -z $(IS_BUILD_ENV_VALID) ]; then \
		echo "Invalid BUILD_ENV: '$(BUILD_ENV)'. Allowed values are: $(BUILD_ENVS)"; \
		exit 1; \
	fi

check_prod: ### Check if the env is prod
	@if [ $(ENV) == prod ]; then \
		echo "This can only be run on non-production environments."; \
		exit 1; \
	fi

local_only: ### Check if the env is prod
	@if [ $(ENV) != local ]; then \
		echo "This can only be run on the local environment."; \
		exit 1; \
	fi

install_deps: ### Install dependencies
	@uv pip sync $(REQ_TXT);
	@echo "Installed dependencies";

# Group: Development
start: check_prod run ## Start the application containers (includes migrating and seeding)

dev: local_only ## Start the server in the terminal
	@$(VENV_BIN)/fastapi dev across_data_ingestion/main.py --host 0.0.0.0 --port 8001

stop: local_only ## Stop the server container
	@$(DOCKER_COMPOSE) down app

stop_all: local_only ## Stop all containers
	@$(DOCKER_COMPOSE) down -v

build: ## Build the containers (does not run them)
	@DOCKER_BUILDKIT=1 $(DOCKER_COMPOSE) build --build-arg BUILD_ENV=$(BUILD_ENV)

restart: local_only ## Restarts the app container
	@$(DOCKER_COMPOSE) restart

reset: local_only ## Resets the db containers and volumes
	@$(call ask,\
		"Proceeding will reset the db and delete any existing data.", \
		$(MAKE) stop_all && $(MAKE) start,\
		"Reset aborted."\
	);

hard_reset: local_only ## Hard reset and rebuild everything (basically `rm -rf` for the entire stack)
	@$(call ask,\
		"Proceeding will reset everything locally.", \
		$(MAKE) stop_all && $(MAKE) rm_imgs && $(MAKE) start,\
		"Reset aborted."\
	);

tail_logs: ## Output a tail of logs for the server
	@$(DOCKER_COMPOSE) logs -ft app

temp_run: ## Start a temporary container from an image with a bash shell for debugging
	@docker run --rm -it --entrypoint=/bin/bash across-data-ingestion-app


# Group: Testing
test: ## Run automated tests
	@$(VENV_BIN)/pytest --cov=across_data_ingestion --cov=broker_alert tests/**;

lint: ## Run linting
	@$(VENV_BIN)/pre-commit run --all-files;

types: ## Run type checks
	@$(VENV_BIN)/mypy;

# Group: Running
run: ## Run the containers
	@$(DOCKER_COMPOSE) up -d --wait --wait-timeout 30

# Group: Deployment
push: ## Build, tag, and push an image to ECR
	@aws ecr get-login-password \
    	--region us-east-2 | \
    	docker login \
			--username AWS \
			--password-stdin 905418122838.dkr.ecr.us-east-2.amazonaws.com

	@$(MAKE) build_deploy TAG=$(TAG)

	@docker tag \
		data-ingestion:$(TAG) \
		905418122838.dkr.ecr.us-east-2.amazonaws.com/data-ingestion:$(TAG)

	@docker push 905418122838.dkr.ecr.us-east-2.amazonaws.com/data-ingestion:$(TAG)

build_deploy: ## Build the containers for deployment -- does not use docker-compose
	@DOCKER_BUILDKIT=1 docker build \
		-t data-ingestion:$(TAG) \
		--no-cache \
		--platform linux/amd64 \
		--provenance false \
		--build-arg BUILD_ENV=deploy .

build_lambda: ## Build a Lambda zip into dist/lambda/<FUNCTION>.zip (FUNCTION=kafka-alerts)
	@if [ -z "$(filter $(FUNCTION),$(LAMBDA_FUNCTIONS))" ]; then \
		echo "Invalid FUNCTION: '$(FUNCTION)'. Allowed values are: $(LAMBDA_FUNCTIONS)"; \
		exit 1; \
	fi
	@rm -rf $(LAMBDA_BUILD_DIR) && mkdir -p $(LAMBDA_BUILD_DIR)
	@cd $(LAMBDA_DIR) && uv export --package $(FUNCTION) --frozen --no-dev --no-editable --no-emit-project --quiet | \
		uv pip install \
			--no-compile-bytecode \
			--no-installer-metadata \
			--python-platform x86_64-manylinux2014 \
			--python $(LAMBDA_PYTHON) \
			--target $(abspath $(LAMBDA_BUILD_DIR)) \
			--only-binary :all: \
			--no-binary broker-alert-common \
		-r /dev/stdin
	@rm -f $(LAMBDA_ZIP) && cd $(LAMBDA_BUILD_DIR) && zip -qrX $(abspath $(LAMBDA_ZIP)) . -x .lock
	@rm -rf $(LAMBDA_BUILD_DIR)
	@echo "Built $(LAMBDA_ZIP)"

# Group: Cleaning
clean: ## Clean virtual env
	@rm -rf $(VENV_DIR)
	@echo "Cleaned up environment."

prune: ## prune the images and containers
	@docker container prune
	@docker image prune

rm_imgs: ## Delete images associated with the application.
	@$(DOCKER_COMPOSE) down --rmi all
