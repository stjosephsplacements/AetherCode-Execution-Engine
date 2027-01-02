# go-judge sandbox image: C, C++ (gcc), Java, Go, Python, JavaScript (Node),
# TypeScript (Bun), SQLite. PostgreSQL runs against the exec-postgres service.
#
# Base image pinned to v1.13.0 (the version the engine is validated against).
# To update: docker pull criyle/go-judge:<new-tag> && docker inspect --format='{{.RepoDigests}}' criyle/go-judge:<new-tag>
FROM criyle/go-judge:v1.13.0@sha256:045fc695345e87aefd1aefe18f68a1b7c9307709519a92c8faa627a5599f145b AS go-judge

# Toolchains come from the vendors' official images (latest releases), copied
# under /usr/local because the sandbox only bind-mounts /usr, /bin and /lib.
FROM golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS go
FROM node:26.15.1-trixie-slim@sha256:a74d637856659a6f5bb7e8e815a0c9c0be1901711ae0d0279c1e8a53e8d0c27e AS node
FROM oven/bun:1.5.0@sha256:01967713f1169462f5d7a800801b3371a1061262bb44b9425a9049cee5d8eed8 AS bun
FROM python:3.15.3-slim-trixie@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a AS py
FROM eclipse-temurin:27-jdk@sha256:aa7488aba88894cbf34bd8f278353741e7382aaa8e53599a21b74dde45bf5351 AS jdk
FROM gcc:16@sha256:e2338072078aed0635b9e06de17d9fe2692adbd6d86515523e9f7cb635dc2e34 AS gcc
FROM debian:trixie-slim@sha256:ab3b3c8c5159eebfca4376430132d53c4d425f869c765ecbe47177a030da575d AS sqlite
ARG SQLITE_ZIP=sqlite-autoconf-3550000
ARG SQLITE_SHA3_256=21ba795069fe2197759d1622c281c299e1953c6640c327bc5604e2b0a8367a27
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl gcc libc6-dev make openssl \
 && curl -fsSL "https://sqlite.org/2026/${SQLITE_ZIP}.tar.gz" -o /tmp/sqlite.tar.gz \
 && test "$(openssl dgst -sha3-256 -r /tmp/sqlite.tar.gz | cut -d ' ' -f 1)" = "${SQLITE_SHA3_256}" \
 && tar xzf /tmp/sqlite.tar.gz -C /tmp
WORKDIR /tmp/${SQLITE_ZIP}
RUN ./configure --prefix=/usr/local && make -s -j"$(nproc)" install

FROM debian:trixie-slim@sha256:ab3b3c8c5159eebfca4376430132d53c4d425f869c765ecbe47177a030da575d
COPY --from=gcc /usr/local/ /usr/local/
COPY --from=py /usr/local/ /usr/local/
COPY --from=go /usr/local/go /usr/local/go
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
COPY --from=jdk /opt/java/openjdk /usr/local/jdk
COPY --from=sqlite /usr/local/bin/sqlite3 /usr/local/bin/sqlite3
RUN apt-get update && apt-get install -y --no-install-recommends libc6-dev binutils libsqlite3-0 \
 && rm -rf /var/lib/apt/lists/* \
 && echo /usr/local/lib64 > /etc/ld.so.conf.d/local.conf && echo /usr/local/lib >> /etc/ld.so.conf.d/local.conf && ldconfig \
 && for b in gcc g++ python3 node bun sqlite3; do ln -sf /usr/local/bin/$b /usr/bin/$b; done \
 && rm -f /usr/local/bin/go /usr/local/bin/gofmt /usr/local/bin/gccgo && ln -sf /usr/local/go/bin/go /usr/bin/go \
 && ln -sf /usr/local/jdk/bin/java /usr/bin/java && ln -sf /usr/local/jdk/bin/javac /usr/bin/javac \
 && gcc --version | head -1 && python3 --version && node --version && bun --version && go version && javac --version && sqlite3 --version

# Precompiled <bits/stdc++.h>, which nearly every C++ answer includes: compiling it took over three seconds of every
# submission. GCC uses it only for the same flags, so it must match compile_cmd in crates/ae-sandbox/src/languages.toml.
RUN H=$(echo '#include <bits/stdc++.h>' | g++ -x c++ -M - | tr ' ' '\n' | grep 'bits/stdc++.h$') \
 && g++ -O2 -pipe -std=c++23 -x c++-header "$H" -o "$H.gch"

WORKDIR /opt
# Pre-warm Go stdlib build cache so cold Go compiles skip rebuilding stdlib
RUN GOCACHE=/tmp/go-cache HOME=/tmp /usr/bin/go build std || true
COPY --from=go-judge /opt/go-judge /opt/go-judge
COPY mount.yaml /opt/mount.yaml
EXPOSE 5050
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:5050/version')" || exit 1
# go-judge must run as root (it creates cgroups + namespaces for each sandbox).
ENTRYPOINT ["/opt/go-judge"]
