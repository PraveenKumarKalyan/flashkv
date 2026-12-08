FROM ubuntu:24.04 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    ninja-build \
    libssl-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY . .

RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DFLASHKV_BUILD_TESTS=OFF \
    && cmake --build build --target flashkv

FROM ubuntu:24.04 AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    libstdc++6 \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /src/build/flashkv /usr/local/bin/flashkv
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/flashkv"]
