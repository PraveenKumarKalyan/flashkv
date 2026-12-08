export PATH := /opt/homebrew/bin:/usr/local/bin:$(HOME)/.orbstack/bin:/Applications/OrbStack.app/Contents/MacOS/xbin:$(PATH)

CMAKE := $(shell PATH="$(PATH)" command -v cmake)
CTEST := $(shell PATH="$(PATH)" command -v ctest)
DOCKER := $(shell PATH="$(PATH)" command -v docker)
DOCKER_COMPOSE := $(shell PATH="$(PATH)" command -v docker-compose)
ifeq ($(DOCKER_COMPOSE),)
DOCKER_COMPOSE := $(DOCKER) compose
endif

BUILD_DIR ?= build
TSAN_DIR  ?= build-tsan
ASAN_DIR  ?= build-asan
BENCH_DIR ?= build-release

.PHONY: all build test tsan asan bench docker-up docker-down clean

all: build

build:
	$(CMAKE) -S . -B $(BUILD_DIR) -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
	$(CMAKE) --build $(BUILD_DIR)

test: build
	$(CTEST) --test-dir $(BUILD_DIR) --output-on-failure

tsan:
	$(CMAKE) -S . -B $(TSAN_DIR) -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DFLASHKV_SANITIZER=TSAN
	$(CMAKE) --build $(TSAN_DIR)
	$(CTEST) --test-dir $(TSAN_DIR) --output-on-failure

asan:
	$(CMAKE) -S . -B $(ASAN_DIR) -G Ninja -DCMAKE_BUILD_TYPE=Debug -DFLASHKV_SANITIZER=ASAN
	$(CMAKE) --build $(ASAN_DIR)
	$(CTEST) --test-dir $(ASAN_DIR) --output-on-failure

bench:
	$(CMAKE) -S . -B $(BENCH_DIR) -G Ninja -DCMAKE_BUILD_TYPE=Release
	$(CMAKE) --build $(BENCH_DIR) --target flashkv_bench flashkv
	./$(BENCH_DIR)/flashkv_bench

docker-up:
	$(DOCKER_COMPOSE) up --build -d

docker-down:
	$(DOCKER_COMPOSE) down -v

clean:
	rm -rf $(BUILD_DIR) $(TSAN_DIR) $(ASAN_DIR) $(BENCH_DIR)
