SHELL := /bin/bash

PYTHONPATH=./tests

UV_VERSION ?= 0.11.7
UV ?= uv@$(UV_VERSION)
UVX ?= uvx@$(UV_VERSION)

.PHONY: clean
.PHONY: build
.PHONY: build-umadb-bin-release
.PHONY: build-workspace-exclude-python
.PHONY: test
.PHONY: test-workspace-exclude-python
.PHONY: bench-append bench-append-sustained bench-append-1 bench-append-10 bench-append-100 bench-append-1000 bench-append-all
.PHONY: bench-append-cond bench-append-cond-1 bench-append-cond-10 bench-append-cond-100 bench-append-cond-all
.PHONY: bench-append-with-readers
.PHONY: bench-append-throughput-vs-writers
.PHONY: bench-read bench-read-throttled
.PHONY: bench-read-cond
.PHONY: bench-read-with-writers
.PHONY: bench-page-approx-deserialized-bytes
.PHONY: bench-metadata-containers
.PHONY: bench-all
.PHONY: release-crates-dry-run
.PHONY: release-crates-execute
.PHONY: build-cross-umadb-all
.PHONY: build-cross-umadb-x86_64-unknown-linux-musl
.PHONY: build-cross-umadb-aarch64-unknown-linux-musl
.PHONY: build-cross-umadb-x86_64-unknown-linux-gnu
.PHONY: build-cross-umadb-aarch64-unknown-linux-gnu
.PHONY: build-cross-umadb-x86_64-apple-darwin
.PHONY: build-cross-umadb-aarch64-apple-darwin
.PHONY: cross_build_umadb
.PHONY: cross_build_throughput_vs_volume
.PHONY: build-cross-throughput-vs-volume-x86_64-unknown-linux-musl
.PHONY: build-cross-throughput-vs-volume-aarch64-unknown-linux-musl
.PHONY: test-cross-umadb-all
.PHONY: test-cross-umadb-x86_64-unknown-linux-musl
.PHONY: test-cross-umadb-aarch64-unknown-linux-musl
.PHONY: test-cross-umadb-x86_64-unknown-linux-gnu
.PHONY: test-cross-umadb-aarch64-unknown-linux-gnu
.PHONY: test-cross-umadb-x86_64-apple-darwin
.PHONY: test-cross-umadb-aarch64-apple-darwin
.PHONY: install-uv
.PHONY: install-python-tools
.PHONY: upgrade-python-tools
.PHONY: build-umadb-python
.PHONY: test-umadb-python
.PHONY: test-umadb-python-unittests
.PHONY: test-umadb-python-examples-basic-usage
.PHONY: test-umadb-python-examples-pytest-fixtures
.PHONY: python-stubs
.PHONY: lint-umadb-python
.PHONY: maturin-python-develop
.PHONY: maturin-python-build
.PHONY: maturin-python-build-release
.PHONY: self-signed-cert
.PHONY: request-and-verify-openssl-hybrid-key-exchange-group
.PHONY: build-local-docker-arm64
.PHONY: approve-umadb-ts-esbuild
.PHONY: build-and-test-umadb-ts
.PHONY: build-umadb-ts
.PHONY: serve-umadb-ts-with-node
.PHONY: serve-umadb-ts-with-npx
.PHONY: approve-umadb-emmett-esbuild
.PHONY: build-and-test-umadb-emmett

clean:
	cargo clean

build:
	$(MAKE) build-workspace-exclude-python
	$(MAKE) build-umadb-python

build-workspace-exclude-python:
	cargo build --workspace --exclude umadb-python

build-umadb-bin-release:
	RUSTFLAGS="-C target-cpu=native" cargo build --bin umadb --release

test:
	$(MAKE) test-workspace-exclude-python
	$(MAKE) test-umadb-python

test-compare-actual-vs-approx-memory-per-page:
	cargo test -p umadb-benches compare_actual_vs_approx_memory_per_page_type -- --nocapture

test-workspace-exclude-python:
	cargo test --workspace --exclude umadb-python


# Default EVENTS_PER_REQUEST to 10 if not provided
EVENTS_PER_REQUEST ?= 1

bench-all:
	$(MAKE) bench-append-all
	$(MAKE) bench-append-cond-all
	$(MAKE) bench-append-with-readers
	$(MAKE) bench-append-throughput-vs-writers
	$(MAKE) bench-read
	$(MAKE) bench-read-throttled
	$(MAKE) bench-read-cond
	$(MAKE) bench-read-with-writers

bench-append-1:
	$(MAKE) bench-append EVENTS_PER_REQUEST=1

bench-append-10:
	$(MAKE) bench-append EVENTS_PER_REQUEST=10

bench-append-100:
	$(MAKE) bench-append EVENTS_PER_REQUEST=100

bench-append-1000:
	$(MAKE) bench-append EVENTS_PER_REQUEST=1000

bench-append-all:
	$(MAKE) bench-append-1
	$(MAKE) bench-append-10
	$(MAKE) bench-append-100

bench-append:
	@echo "Running benchmark with EVENTS_PER_REQUEST=$(EVENTS_PER_REQUEST)"
	@trap 'kill 0' INT TERM; \
	EVENTS_PER_REQUEST=$(EVENTS_PER_REQUEST) MAX_THREADS=$(MAX_THREADS) cargo bench -p umadb-benches --bench grpc_append_bench && \
	EVENTS_PER_REQUEST=$(EVENTS_PER_REQUEST) MAX_THREADS=$(MAX_THREADS) python ./umadb-benches/benches/grpc_append_bench_plot.py

bench-append-sustained:
	@echo "Running sustained benchmark with EVENTS_PER_REQUEST=$(EVENTS_PER_REQUEST)"
	@trap 'kill 0' INT TERM; \
	cargo run --release -p umadb-benches --bin grpc_append_sustained_bench -- --events-per-request $(EVENTS_PER_REQUEST) --max-writers $(or $(MAX_THREADS),1024) && \
	EVENTS_PER_REQUEST=$(EVENTS_PER_REQUEST) python ./umadb-benches/benches/grpc_append_sustained_plot.py

bench-append-cond-all:
	$(MAKE) bench-append-cond-1
	$(MAKE) bench-append-cond-10
	$(MAKE) bench-append-cond-100

bench-append-cond-1:
	$(MAKE) bench-append-cond EVENTS_PER_REQUEST=1

bench-append-cond-10:
	$(MAKE) bench-append-cond EVENTS_PER_REQUEST=10

bench-append-cond-100:
	$(MAKE) bench-append-cond EVENTS_PER_REQUEST=100

bench-append-cond:
	@echo "Running conditional append benchmark with EVENTS_PER_REQUEST=$(EVENTS_PER_REQUEST)"
	@trap 'kill 0' INT TERM; \
	EVENTS_PER_REQUEST=$(EVENTS_PER_REQUEST) MAX_THREADS=$(MAX_THREADS) cargo bench -p umadb-benches --bench grpc_append_cond_bench && \
	EVENTS_PER_REQUEST=$(EVENTS_PER_REQUEST) MAX_THREADS=$(MAX_THREADS) python ./umadb-benches/benches/grpc_append_cond_bench_plot.py

bench-append-with-readers:
	@echo "Running append with readers benchmark"
	@trap 'kill 0' INT TERM; \
	MAX_THREADS=$(MAX_THREADS) cargo bench -p umadb-benches --bench grpc_append_with_readers_bench && \
	python ./umadb-benches/benches/grpc_append_with_readers_bench_plot.py

bench-append-throughput-vs-writers:
	@echo "Running append throughput vs writers benchmark"
	@trap 'kill 0' INT TERM; \
	cargo run --release -p umadb-benches --bin throughput_vs_writers -- \
		--duration $(or $(TEST_DURATION_SECS),60) \
		--max-writers $(or $(MAX_THREADS),1024) && \
	python ./umadb-benches/benches/grpc_append_throughput_vs_writers_bench_plot.py

bench-read:
	@echo "Running read benchmark"
	@trap 'kill 0' INT TERM; \
	MAX_THREADS=$(MAX_THREADS) BENCH_READ_THROTTLED=$(BENCH_READ_THROTTLED) cargo bench -p umadb-benches --bench grpc_read_bench && \
	MAX_THREADS=$(MAX_THREADS) BENCH_READ_THROTTLED=$(BENCH_READ_THROTTLED) python ./umadb-benches/benches/grpc_read_bench_plot.py

bench-read-throttled:
	$(MAKE) bench-read BENCH_READ_THROTTLED=1

bench-read-cond:
	@echo "Running conditional read benchmark"
	@trap 'kill 0' INT TERM; \
	MAX_THREADS=$(MAX_THREADS) cargo bench -p umadb-benches --bench grpc_read_cond_bench && \
	MAX_THREADS=$(MAX_THREADS) python ./umadb-benches/benches/grpc_read_cond_bench_plot.py

bench-read-with-writers:
	@echo "Running read with writers benchmark"
	@trap 'kill 0' INT TERM; \
	MAX_THREADS=$(MAX_THREADS) cargo bench -p umadb-benches --bench grpc_read_with_writers_bench && \
	MAX_THREADS=$(MAX_THREADS) python ./umadb-benches/benches/grpc_read_with_writers_bench_plot.py

bench-throughput-vs-volume:
	@trap 'kill 0' INT TERM; \
	cargo bench -p umadb-benches --bench throughput_vs_volume

bench-page-approx-deserialized-bytes:
	cargo bench -p umadb-benches --bench page_approx_deserialized_bytes_bench

bench-metadata-containers:
	@echo "Running metadata container benchmark"
	cargo bench -p umadb-benches --bench metadata_container_bench


release-crates-dry-run:
	PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 cargo release --workspace

release-crates-execute:
	PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 PUBLISH_GRACE_SLEEP=30 cargo release --workspace --execute


# ---------------------------------------------
# Cross Build Helpers
# ---------------------------------------------

CROSS := $(shell command -v cross 2>/dev/null)
CARGO := cargo

# Detect host architecture
HOST_ARCH := $(shell uname -m)

# Detect host OS
HOST_OS := $(shell uname -s)


# ---------------------------------------------
# New ZigBuild Helpers (To replace cross)
# ---------------------------------------------

ensure_zigbuild:
	@if ! command -v cargo-zigbuild &> /dev/null; then \
		echo "🔧 Installing cargo-zigbuild..."; \
		pipx install cargo-zigbuild; \
	fi
	@if ! command -v zig &> /dev/null; then \
		echo "🔧 Installing zig via pipx..."; \
		pipx install ziglang; \
		echo "🔗 Symlinking python-zig to zig..."; \
		ln -sf $$(command -v python-zig) $$(dirname $$(command -v python-zig))/zig; \
	fi

# Default CPU level if not explicitly provided
CPU_LEVEL ?= x86-64-v2

zig_build_umadb: ensure_zigbuild
	@echo "🚀 Building RUST_TARGET: $(RUST_TARGET)"
	rustup target add $(RUST_TARGET)
	@if [[ "$(RUST_TARGET)" == *"x86_64-unknown-linux-gnu"* ]]; then \
	   RUSTFLAGS="-C target-cpu=$(CPU_LEVEL)" AWS_LC_SYS_CMAKE_BUILDER=1 cargo zigbuild --release --target $(RUST_TARGET).2.34 --package umadb; \
	elif [[ "$(RUST_TARGET)" == *"linux-gnu"* ]]; then \
	   AWS_LC_SYS_CMAKE_BUILDER=1 cargo zigbuild --release --target $(RUST_TARGET).2.34 --package umadb; \
	elif [[ "$(RUST_TARGET)" == *"x86_64-unknown-linux-musl"* ]]; then \
	   RUSTFLAGS="-C target-cpu=$(CPU_LEVEL)" AWS_LC_SYS_CMAKE_BUILDER=1 cargo zigbuild --release --target $(RUST_TARGET) --package umadb; \
	elif [[ "$(RUST_TARGET)" == *"linux-musl"* ]]; then \
	   AWS_LC_SYS_CMAKE_BUILDER=1 cargo zigbuild --release --target $(RUST_TARGET) --package umadb; \
	else \
	   AWS_LC_SYS_CMAKE_BUILDER=1 cargo build --release --target $(RUST_TARGET) --package umadb; \
	fi

# ---------------------------------------------
# New Build Targets (Using ZigBuild)
# ---------------------------------------------

PHONY: build-zig-umadb-x86_64-unknown-linux-gnu
build-zig-umadb-x86_64-unknown-linux-gnu:
	$(MAKE) zig_build_umadb RUST_TARGET=x86_64-unknown-linux-gnu CPU_LEVEL=$(CPU_LEVEL)

PHONY: build-zig-umadb-aarch64-unknown-linux-gnu
build-zig-umadb-aarch64-unknown-linux-gnu:
	$(MAKE) zig_build_umadb RUST_TARGET=aarch64-unknown-linux-gnu

.PHONY: build-zig-umadb-x86_64-unknown-linux-musl
build-zig-umadb-x86_64-unknown-linux-musl:
	$(MAKE) zig_build_umadb RUST_TARGET=x86_64-unknown-linux-musl CPU_LEVEL=$(CPU_LEVEL)

.PHONY: build-zig-umadb-aarch64-unknown-linux-musl
build-zig-umadb-aarch64-unknown-linux-musl:
	$(MAKE) zig_build_umadb RUST_TARGET=aarch64-unknown-linux-musl

PHONY: build-zig-umadb-x86_64-apple-darwin
build-zig-umadb-x86_64-apple-darwin:
	$(MAKE) zig_build_umadb RUST_TARGET=x86_64-apple-darwin

PHONY: build-zig-umadb-aarch64-apple-darwin
build-zig-umadb-aarch64-apple-darwin:
	$(MAKE) zig_build_umadb RUST_TARGET=aarch64-apple-darwin


PHONY: build-zig-umadb-all
build-zig-umadb-all: \
	build-zig-umadb-x86_64-unknown-linux-gnu \
	build-zig-umadb-aarch64-unknown-linux-gnu \
	build-zig-umadb-x86_64-unknown-linux-musl \
	build-zig-umadb-aarch64-unknown-linux-musl \
	build-zig-umadb-x86_64-apple-darwin \
	build-zig-umadb-aarch64-apple-darwin



#
# Old cross things....
#


# Install cross if needed
ensure_cross:
	@if [ -z "$(CROSS)" ]; then \
		echo "🔧 Installing cross..."; \
		cargo install cross --git https://github.com/cross-rs/cross || exit 1; \
	else \
		echo "🔧 Found cross..."; \
	fi

# Install rust target
ensure_target:
	@echo "🔧 Ensuring Rust target: $(RUST_TARGET)"
	rustup target add $(RUST_TARGET)


# Helper to build with platform if needed
cross_build_umadb:
	$(MAKE) ensure_cross
	$(MAKE) ensure_target
	TARGET_ARCH=`echo "$(RUST_TARGET)" | cut -d"-" -f1`; \
	TARGET_OS=`echo "$(RUST_TARGET)" | cut -d"-" -f3`; \
	TARGET_ABI=`echo "$(RUST_TARGET)" | cut -d"-" -f4`; \
	if [ "$(HOST_ARCH)" = "arm64" ]; then HOST_ARCH=aarch64; else HOST_ARCH=$(HOST_ARCH); fi; \
	echo "🚀 Building RUST_TARGET: $$RUST_TARGET"; \
	echo "BIN_PATH: $$BIN_PATH"; \
	echo "Target Arch: $$TARGET_ARCH"; \
	echo "Target OS: $$TARGET_OS"; \
	echo "Host Arch: $$HOST_ARCH"; \
	echo "Host OS: $$HOST_OS"; \
	if [ $$HOST_OS = "Darwin" ] && [ $$TARGET_OS == "darwin" ]; then \
		echo "🏃 Running build with cargo directly on macOS host..."; \
      	CARGO_BUILD_BUILD_DIR="target/$(RUST_TARGET)/build" cargo build --release --target "$(RUST_TARGET)" --package umadb; \
	else \
	  	echo "🐳 Running build with cross on Docker"; \
      	CARGO_BUILD_BUILD_DIR="target/$(RUST_TARGET)/build" cross build --release --target "$(RUST_TARGET)" --package umadb; \
	fi

# Helper to build with platform if needed
cross_build_throughput_vs_volume:
	$(MAKE) ensure_cross
	$(MAKE) ensure_target
	TARGET_ARCH=`echo "$(RUST_TARGET)" | cut -d"-" -f1`; \
	TARGET_OS=`echo "$(RUST_TARGET)" | cut -d"-" -f3`; \
	TARGET_ABI=`echo "$(RUST_TARGET)" | cut -d"-" -f4`; \
	if [ "$(HOST_ARCH)" = "arm64" ]; then HOST_ARCH=aarch64; else HOST_ARCH=$(HOST_ARCH); fi; \
	echo "🚀 Building RUST_TARGET: $$RUST_TARGET"; \
	echo "BIN_PATH: $$BIN_PATH"; \
	echo "Target Arch: $$TARGET_ARCH"; \
	echo "Target OS: $$TARGET_OS"; \
	echo "Host Arch: $$HOST_ARCH"; \
	echo "Host OS: $$HOST_OS"; \
	if [ $$HOST_OS = "Darwin" ] && [ $$TARGET_OS == "darwin" ]; then \
		echo "🏃 Running build with cargo directly on macOS host..."; \
      	CARGO_BUILD_BUILD_DIR="target/$(RUST_TARGET)/build" cargo build --release --target "$(RUST_TARGET)" --package umadb-benches; \
	else \
	  	echo "🐳 Running build with cross on Docker"; \
      	CARGO_BUILD_BUILD_DIR="target/$(RUST_TARGET)/build" cross build --release --target "$(RUST_TARGET)" --package umadb-benches; \
	fi


# ---------------------------------------------
# Build targets
# ---------------------------------------------

build-cross-umadb-x86_64-unknown-linux-musl:
	$(MAKE) cross_build_umadb RUST_TARGET=x86_64-unknown-linux-musl

build-cross-umadb-aarch64-unknown-linux-musl:
	$(MAKE) cross_build_umadb RUST_TARGET=aarch64-unknown-linux-musl

build-cross-umadb-x86_64-unknown-linux-gnu:
	$(MAKE) cross_build_umadb RUST_TARGET=x86_64-unknown-linux-gnu

build-cross-umadb-aarch64-unknown-linux-gnu:
	$(MAKE) cross_build_umadb RUST_TARGET=aarch64-unknown-linux-gnu

build-cross-umadb-x86_64-apple-darwin:
	$(MAKE) cross_build_umadb RUST_TARGET=x86_64-apple-darwin

build-cross-umadb-aarch64-apple-darwin:
	$(MAKE) cross_build_umadb RUST_TARGET=aarch64-apple-darwin

build-cross-umadb-all: \
	build-cross-umadb-x86_64-unknown-linux-musl \
	build-cross-umadb-aarch64-unknown-linux-musl \
	build-cross-umadb-x86_64-unknown-linux-gnu \
	build-cross-umadb-aarch64-unknown-linux-gnu \
	build-cross-umadb-x86_64-apple-darwin \
	build-cross-umadb-aarch64-apple-darwin

build-cross-throughput-vs-volume-x86_64-unknown-linux-musl:
	$(MAKE) cross_build_throughput_vs_volume RUST_TARGET=x86_64-unknown-linux-musl

build-cross-throughput-vs-volume-aarch64-unknown-linux-musl:
	$(MAKE) cross_build_throughput_vs_volume RUST_TARGET=aarch64-unknown-linux-musl


# ---------------------------------------------
# Test targets
# ---------------------------------------------

# Detect host architecture
export HOST_ARCH := $(shell uname -m)

# Detect host OS
export HOST_OS := $(shell uname -s)


run_binary:
	RUST_TARGET=$(RUST_TARGET); \
	BIN_PATH="target/$$RUST_TARGET/release/umadb"; \
	TARGET_ARCH=`echo "$(RUST_TARGET)" | cut -d"-" -f1`; \
	TARGET_OS=`echo "$(RUST_TARGET)" | cut -d"-" -f3`; \
	TARGET_ABI=`echo "$(RUST_TARGET)" | cut -d"-" -f4`; \
	if [ "$(HOST_ARCH)" = "arm64" ]; then HOST_ARCH=aarch64; else HOST_ARCH=$(HOST_ARCH); fi; \
	echo "Rust target: $$RUST_TARGET"; \
	echo "BIN_PATH: $$BIN_PATH"; \
	echo "Target Arch: $$TARGET_ARCH"; \
	echo "Target OS: $$TARGET_OS"; \
	echo "Host Arch: $$HOST_ARCH"; \
	echo "Host OS: $$HOST_OS"; \
	if [ $$HOST_OS = "Darwin" ] && [ $$TARGET_OS = "darwin" ] && [ $$TARGET_ARCH = $$HOST_ARCH ]; then \
		echo "🏃 Running $$BIN_PATH directly on macOS host..."; \
		"$$BIN_PATH" --version; \
	elif [ $$HOST_OS = "Darwin" ] && [ $$TARGET_OS = "darwin" ] && [ $$TARGET_ARCH = "x86_64" ]; then \
		echo "🏃 Running $$BIN_PATH directly on macOS host with Rosetta..."; \
		arch -x86_64 $$BIN_PATH --version; \
	elif [ $$HOST_OS = "Linux" ] && [ $$TARGET_OS = "linux" ] && [ $$TARGET_ARCH = $$HOST_ARCH ]; then \
		echo "🏃 Running $$BIN_PATH directly on Linux host..."; \
		"$$BIN_PATH" --version; \
	elif [ $$TARGET_OS = "linux" ]; then \
		if [ $$TARGET_ARCH = "aarch64" ]; then PLATFORM=linux/arm64; else PLATFORM=linux/amd64; fi; \
		if [ $$TARGET_ABI = "musl" ]; then IMAGE=alpine:3.18; else IMAGE=debian:stable-slim; fi; \
		echo "🐳 Running $$BIN_PATH in Docker, platform: $$PLATFORM, image: $$IMAGE"; \
		docker run --rm --platform $$PLATFORM -v $$(pwd)/$$(dirname "$$BIN_PATH"):/usr/local/bin $$IMAGE sh -c "/usr/local/bin/umadb --version"; \
	else \
		echo "❌ Cannot run $$BIN_PATH on this host or via Docker"; \
		exit 1; \
	fi


# Linux x86_64 MUSL
test-cross-umadb-x86_64-unknown-linux-musl:
	$(MAKE) run_binary RUST_TARGET=x86_64-unknown-linux-musl

# Linux aarch64 MUSL
test-cross-umadb-aarch64-unknown-linux-musl:
	$(MAKE) run_binary RUST_TARGET=aarch64-unknown-linux-musl

# Linux x86_64 GNU
test-cross-umadb-x86_64-unknown-linux-gnu:
	$(MAKE) run_binary RUST_TARGET=x86_64-unknown-linux-gnu

# Linux aarch64 GNU
test-cross-umadb-aarch64-unknown-linux-gnu:
	$(MAKE) run_binary RUST_TARGET=aarch64-unknown-linux-gnu

# macOS x86_64
test-cross-umadb-x86_64-apple-darwin:
	$(MAKE) run_binary RUST_TARGET=x86_64-apple-darwin

# macOS aarch64
test-cross-umadb-aarch64-apple-darwin:
	$(MAKE) run_binary RUST_TARGET=aarch64-apple-darwin

# Run all tests
test-cross-umadb-all: test-cross-umadb-x86_64-unknown-linux-musl \
          test-cross-umadb-aarch64-unknown-linux-musl \
          test-cross-umadb-x86_64-unknown-linux-gnu \
          test-cross-umadb-aarch64-unknown-linux-gnu \
          test-cross-umadb-x86_64-apple-darwin \
          test-cross-umadb-aarch64-apple-darwin
	@echo "✅ All binaries tested!"

install-uv:
	@pipx install --suffix="@$(UV_VERSION)" "uv==$(UV_VERSION)"
	$(UV) --version

install-python-tools:
	$(UV) sync

upgrade-python-tools:
	$(UV) lock --upgrade

build-umadb-python: python-stubs maturin-python-develop

python-stubs:
	cargo run --bin stub_gen --no-default-features
	$(MAKE) lint-umadb-python

lint-umadb-python:
	$(UV) run mypy --strict --platform linux ./umadb-python
	$(UV) run mypy --strict --platform darwin ./umadb-python
	$(UV) run mypy --strict --platform win32 ./umadb-python

maturin-python-develop:
	PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 $(UV) run maturin develop --uv -m umadb-python/Cargo.toml

maturin-python-build:
	PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 $(UV) run maturin build -m umadb-python/Cargo.toml

maturin-python-build-release:
	PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 $(UV) run maturin build --release -m umadb-python/Cargo.toml

test-umadb-python:
	$(MAKE) test-umadb-python-unittests
	$(MAKE) test-umadb-python-examples-basic-usage
	$(MAKE) test-umadb-python-examples-pytest-fixtures

test-umadb-python-examples-basic-usage:
	$(MAKE) self-signed-cert
	{ \
	  set -e; \
	  export UMADB_TLS_CERT=./server.pem; \
	  export UMADB_TLS_KEY=./server.key; \
	  export UMADB_API_KEY=something-something; \
	  cargo build --bin umadb; \
	  ./target/debug/umadb --db-path=./uma-tmp.db & \
	  pid=$$!; \
	  trap "echo 'Cleaning up…'; kill -SIGINT $$pid 2>/dev/null || true; wait $$pid 2>/dev/null || true; rm -f ./uma-tmp.db" EXIT; \
	  echo 'PID:' $$pid; \
	  sleep 1; \
	  $(UV) run python ./umadb-python/examples/basic_usage.py; \
	  echo 'Python basic usage examples succeeded'; \
	  $(MAKE) request-and-verify-openssl-hybrid-key-exchange-group ; \
	}

test-umadb-python-examples-pytest-fixtures:
	$(UV) run python -m pytest -v ./umadb-python/examples/pytest_fixtures.py

test-umadb-python-unittests:
	$(UV) run python -m unittest discover -v ./umadb-python/tests

self-signed-cert:
	openssl req \
      -x509 \
      -newkey ed25519 \
      -keyout server.key \
      -out server.pem \
      -days 365 \
      -nodes \
      -subj "/CN=localhost" \
      -addext "basicConstraints = CA:FALSE" \
      -addext "subjectAltName = DNS:localhost,IP:127.0.0.1"

request-and-verify-openssl-hybrid-key-exchange-group:
	openssl s_client \
      -connect localhost:50051 \
      -servername localhost \
      -tls1_3 \
      -groups X25519MLKEM768 \
      -CAfile server.pem \
      -verify_return_error \
      -brief </dev/null 2>&1 \
      | tee /dev/stderr \
      | grep -q "Negotiated TLS1.3 group: X25519MLKEM768" \
      || { echo "ERROR: Expected 'Negotiated TLS1.3 group: X25519MLKEM768' in openssl output" >&2; exit 1; }

build-local-docker-arm64:
	make build-cross-umadb-aarch64-unknown-linux-gnu
	mkdir -p binaries/linux/arm64
	cp target/aarch64-unknown-linux-gnu/release/umadb binaries/linux/arm64/
	docker build --build-arg TARGETPLATFORM=linux/arm64 -t umadb:local .
	rm -r binaries/linux/arm64

approve-umadb-ts-esbuild:
	cd umadb-ts && npm install-scripts approve esbuild

build-and-test-umadb-ts:
	cd umadb-ts && \
	npm install && \
	npm run build:debug && \
	npm test

build-umadb-ts:
	cd umadb-ts && \
	npm install && \
	npm run build

serve-umadb-ts-with-npx:
	cd umadb-ts && npx umadb

serve-umadb-ts-with-node:
	node ./umadb-ts/dist/cli.js

approve-umadb-emmett-esbuild:
	cd umadb-emmett && npm install-scripts approve esbuild

build-and-test-umadb-emmett:
	cd umadb-emmett && \
	npm install && \
	npm run build && \
	npm test
