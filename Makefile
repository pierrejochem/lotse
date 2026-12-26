# Shortcuts for the common tasks. `make` lists them.
ADDR ?= 127.0.0.1:8080

.DEFAULT_GOAL := help
.PHONY: help dev stop build web test lint fmt check clean release release-tools release-verify sdk-test sdk-csharp-test sdk-node-test sdk-vectors sdk-vectors-check kafka-messages kafka-clients-test kafka-franz-test kafka-scripts-test kafka-java-test kafka-connect-test

help: ## List the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-18s %s\n", $$1, $$2}'

console/web/node_modules: console/web/package-lock.json
	cd console/web && npm ci
	@touch $@

web: console/web/node_modules ## Build the web app
	cd console/web && npm run build

console/web/dist:
	$(MAKE) web

dev: console/web/dist ## Three nodes and the console on ADDR, with sample traffic (Ctrl-C stops)
	cargo run -p lotse-console --example local_cluster -- $(ADDR)

stop: ## Stop a dev environment running in the background
	-pkill -f "[e]xamples/local_cluster"

build: web ## Build the web app and the whole workspace
	cargo build --workspace

test: ## Run all tests and short simulations
	cargo test --workspace

lint: ## Clippy, warnings are errors
	cargo clippy --workspace --all-targets -- -D warnings

fmt: ## Format the code
	cargo fmt --all

check: ## What CI checks first: format, clippy, tests
	cargo fmt --all --check
	$(MAKE) lint test

release-tools: ## Install the pinned release tools of packaging/release.env
	packaging/tools.sh

release: ## Build a reproducible release into dist/ (VERSION=1.2.3, ARCH=all|amd64|arm64)
	@test -n "$(VERSION)" || { echo "make release VERSION=1.2.3 [ARCH=amd64]"; exit 2; }
	packaging/release.sh --arch $(or $(ARCH),all) $(VERSION)

release-verify: ## Rebuild a published release and compare (VERSION=1.2.3 SUMS=path/to/SHA256SUMS)
	@test -n "$(VERSION)" -a -n "$(SUMS)" || { echo "make release-verify VERSION=1.2.3 SUMS=SHA256SUMS"; exit 2; }
	packaging/release.sh --arch $(or $(ARCH),all) --verify $(SUMS) $(VERSION)

VECTORS = cargo run -q -p lotse-proto --features samples --example vectors --

sdk-vectors: ## Regenerate the golden vectors in sdk/conformance from the Rust codec
	$(VECTORS) sdk/conformance

sdk-vectors-check: ## Fail if sdk/conformance differs from what the Rust codec writes now
	@dir=$$(mktemp -d) && trap 'rm -rf "$$dir"' EXIT && \
		$(VECTORS) "$$dir" && \
		diff -r sdk/conformance "$$dir" && echo "sdk/conformance matches the Rust codec"

sdk-test: sdk-vectors-check ## Check the vectors, then test the Java, Kotlin, C# and Node.js SDKs (LOTSE_BIN adds the real-node tests)
	cd sdk/java && ./gradlew check
	cd sdk/kotlin && ./gradlew check
	$(MAKE) sdk-csharp-test sdk-node-test

sdk-csharp-test: ## Test the C# SDK, with and without the codecs (needs the .NET 10 SDK on PATH)
	cd sdk/csharp && dotnet test Lotse.sln

sdk-node-test: ## Test the Node.js SDK (needs Node.js 20+)
	cd sdk/node && npm ci && npm test

kafka-messages: ## Regenerate crates/lotse-kafka/src/messages from Kafka's message definitions in crates/lotse-kafka/schema
	cargo run -q -p lotse-kafka-gen

kafka-clients-test: ## Test a Kafka listener with real clients (Python 3 with confluent-kafka 2.16 and kafka-python 3.0.13, Linux)
	tests/kafka-clients/run.sh

kafka-franz-test: ## franz-go's integration tests against a Kafka listener (Go 1.26, Linux)
	tests/kafka-suites/franz.sh

kafka-scripts-test: ## Apache Kafka's kafka-*.sh tools against a Kafka listener (Java 17, Linux)
	tests/kafka-suites/scripts.sh

kafka-java-test: ## Apache Kafka's Java clients against a Kafka listener (Java 17, Linux)
	tests/kafka-suites/java.sh

kafka-connect-test: ## Kafka Connect standalone against a Kafka listener (Java 17, Linux)
	tests/kafka-suites/connect.sh

clean: ## Remove build output of the web app and cargo
	rm -rf console/web/dist
	cargo clean
