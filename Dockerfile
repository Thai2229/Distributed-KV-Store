FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake g++ make libgtest-dev libgrpc++-dev protobuf-compiler-grpc libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
    && cmake --build build -j"$(nproc)" --target kvserver kvctl

FROM ubuntu:24.04
# Pulls in grpc, protobuf, abseil, re2, cares, ssl transitively.
RUN apt-get update && apt-get install -y --no-install-recommends libgrpc++1.51t64 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --no-create-home kv \
    && mkdir /data && chown kv /data
COPY --from=build /src/build/kvserver /src/build/kvctl /usr/local/bin/
VOLUME /data
EXPOSE 50051
USER kv
ENTRYPOINT ["kvserver"]
