ENV_FILE := .env

# .env не хранится в репозитории; для compose/миграций создайте его из .env.example
-include $(ENV_FILE)
export

BUILD_DIR := ./build
DOCKER_COMPOSE := docker compose -f $(BUILD_DIR)/docker-compose.test.yml
MIGRATION_DIR := $(PWD)/pgxsm_test/migrations
MOCKERY ?= mockery
MOCKERY_VERSION ?= v3.7.4
GOLANGCI_LINT ?= golangci-lint
GOLANGCI_LINT_VERSION ?= v2.14.0
COVERAGE_PROFILE ?= coverage.out
COVERAGE_MIN_TOTAL ?= 90
COVERAGE_MIN_DIFF ?= 80
COVERAGE_BASE_REF ?=
CONTRIB_MODULES := contrib/prometheus contrib/otel

.PHONY: help
help:
	@echo "Доступные команды:"
	@echo ""
	@echo "  make compose-up          - Поднять PostgreSQL (2 шарда) и дождаться готовности"
	@echo "  make compose-down        - Остановить PostgreSQL"
	@echo "  make up                  - Поднять PostgreSQL и применить миграции"
	@echo "  make migrate             - Применить миграции к шардам"
	@echo "  make mocks-install       - Установить mockery $(MOCKERY_VERSION)"
	@echo "  make mocks               - Сгенерировать моки через mockery"
	@echo "  make lint-install        - Установить golangci-lint $(GOLANGCI_LINT_VERSION)"
	@echo "  make lint                - Запустить golangci-lint (ядро и contrib)"
	@echo "  make vet                 - Запустить go vet (ядро, интеграционные тесты, contrib)"
	@echo "  make test                - Запустить юнит-тесты (ядро и contrib)"
	@echo "  make test-race           - Запустить юнит-тесты с race detector"
	@echo "  make coverage            - Проверить покрытие юнит-тестами (COVERAGE_MIN_TOTAL, COVERAGE_MIN_DIFF, COVERAGE_BASE_REF)"
	@echo "  make integration-test    - Запустить интеграционные тесты на локальном PostgreSQL"
	@echo "  make clean               - Остановить контейнеры и удалить данные/артефакты покрытия"
	@echo "  make shell-shard_1       - Подключиться к psql на shard-1"
	@echo "  make shell-shard_2       - Подключиться к psql на shard-2"

.PHONY: require-env
require-env:
	@test -f $(ENV_FILE) || { echo "Файл $(ENV_FILE) не найден. Выполните: cp .env.example .env"; exit 1; }

.PHONY: up
up: compose-up migrate

.PHONY: compose-up
compose-up: require-env
	$(DOCKER_COMPOSE) up -d --wait

.PHONY: compose-down
compose-down: require-env
	$(DOCKER_COMPOSE) down

.PHONY: migrate
migrate: require-env
	@echo "Применяем миграции на shard-1 (порт $(PGXSM_SHARD_1_PORT))..."
	$(DOCKER_COMPOSE) exec -T pgxsm-shard-1-cluster psql -v ON_ERROR_STOP=1 -U $(PGXSM_SHARD_1_USER) -d $(PGXSM_SHARD_1_DB_NAME) < $(MIGRATION_DIR)/pg_shard_1.sql
	@echo "Применяем миграции на shard-2 (порт $(PGXSM_SHARD_2_PORT))..."
	$(DOCKER_COMPOSE) exec -T pgxsm-shard-2-cluster psql -v ON_ERROR_STOP=1 -U $(PGXSM_SHARD_2_USER) -d $(PGXSM_SHARD_2_DB_NAME) < $(MIGRATION_DIR)/pg_shard_2.sql
	@echo "Миграции применены"

.PHONY: mocks-install
mocks-install:
	go install github.com/vektra/mockery/v3@$(MOCKERY_VERSION)

.PHONY: mocks
mocks:
	$(MOCKERY)

.PHONY: lint-install
lint-install:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: lint
lint:
	$(GOLANGCI_LINT) run
	@for mod in $(CONTRIB_MODULES); do \
		echo "golangci-lint $$mod"; \
		(cd $$mod && $(GOLANGCI_LINT) run) || exit 1; \
	done

.PHONY: vet
vet:
	go vet ./...
	go vet -tags=pgxsm_integration ./pgxsm_test/...
	@for mod in $(CONTRIB_MODULES); do \
		(cd $$mod && go vet ./...) || exit 1; \
	done

.PHONY: test
test:
	go test -count=1 ./...
	@for mod in $(CONTRIB_MODULES); do \
		(cd $$mod && go test -count=1 ./...) || exit 1; \
	done

.PHONY: test-race
test-race:
	go test -count=1 -race ./...
	@for mod in $(CONTRIB_MODULES); do \
		(cd $$mod && go test -count=1 -race ./...) || exit 1; \
	done

.PHONY: coverage
coverage:
	go test -count=1 -covermode=atomic -coverpkg=github.com/s-ilyin/pgxsm -coverprofile=$(COVERAGE_PROFILE) .
	COVERAGE_MIN_TOTAL=$(COVERAGE_MIN_TOTAL) COVERAGE_MIN_DIFF=$(COVERAGE_MIN_DIFF) COVERAGE_BASE_REF=$(COVERAGE_BASE_REF) \
		python3 .github/scripts/check_coverage.py --profile $(COVERAGE_PROFILE)

.PHONY: integration-test
integration-test: up
	@echo "Запускаем интеграционные тесты..."
	@status=0; \
	go test -tags=pgxsm_integration -count=1 -v ./pgxsm_test/ || status=$$?; \
	$(DOCKER_COMPOSE) down; \
	exit $$status

.PHONY: clean
clean: require-env
	$(DOCKER_COMPOSE) down -v
	rm -f $(COVERAGE_PROFILE) coverage.html

.PHONY: shell-shard_1
shell-shard_1: require-env
	$(DOCKER_COMPOSE) exec pgxsm-shard-1-cluster psql -U $(PGXSM_SHARD_1_USER) -d $(PGXSM_SHARD_1_DB_NAME)

.PHONY: shell-shard_2
shell-shard_2: require-env
	$(DOCKER_COMPOSE) exec pgxsm-shard-2-cluster psql -U $(PGXSM_SHARD_2_USER) -d $(PGXSM_SHARD_2_DB_NAME)
