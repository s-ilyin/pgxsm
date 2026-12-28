MOCKERY ?= mockery
MOCKERY_VERSION ?= v3.7.4
GOLANGCI_LINT ?= golangci-lint
GOLANGCI_LINT_VERSION ?= v2.14.0
COVERAGE_PROFILE ?= coverage.out
COVERAGE_MIN_TOTAL ?= 90
COVERAGE_MIN_DIFF ?= 80
COVERAGE_BASE_REF ?=

.PHONY: help
help:
	@echo "Доступные команды:"
	@echo ""
	@echo "  make mocks-install       - Установить mockery $(MOCKERY_VERSION)"
	@echo "  make mocks               - Сгенерировать моки через mockery"
	@echo "  make lint-install        - Установить golangci-lint $(GOLANGCI_LINT_VERSION)"
	@echo "  make lint                - Запустить golangci-lint"
	@echo "  make test                - Запустить юнит-тесты"
	@echo "  make test-race           - Запустить юнит-тесты с race detector"
	@echo "  make coverage            - Проверить покрытие юнит-тестами (COVERAGE_MIN_TOTAL, COVERAGE_MIN_DIFF, COVERAGE_BASE_REF)"
	@echo "  make clean               - Удалить артефакты покрытия"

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

.PHONY: test
test:
	go test -count=1 ./...

.PHONY: test-race
test-race:
	go test -count=1 -race ./...

.PHONY: coverage
coverage:
	go test -count=1 -covermode=atomic -coverpkg=github.com/s-ilyin/pgxsm -coverprofile=$(COVERAGE_PROFILE) .
	COVERAGE_MIN_TOTAL=$(COVERAGE_MIN_TOTAL) COVERAGE_MIN_DIFF=$(COVERAGE_MIN_DIFF) COVERAGE_BASE_REF=$(COVERAGE_BASE_REF) \
		python3 .github/scripts/check_coverage.py --profile $(COVERAGE_PROFILE)

.PHONY: clean
clean:
	rm -f $(COVERAGE_PROFILE) coverage.html
