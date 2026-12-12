# go-judge sandbox image with the languages the engine runs:
# C, C++, Java 21, Go, Python 3, JavaScript (Node), SQLite3, Bash, Rust, C#
# (Mono), PHP, Ruby, and Kotlin (pinned kotlinc below). TypeScript (bun) has
# no Debian package; until a pinned release is added, the startup probe reports
# it unavailable (GET /api/v1/languages) and rejects it.
#
# Base image pinned to v1.13.0 (the version the engine is validated against).
# To update: docker pull criyle/go-judge:<new-tag> && docker inspect --format='{{.RepoDigests}}' criyle/go-judge:<new-tag>
FROM criyle/go-judge:v1.13.0@sha256:045fc695345e87aefd1aefe18f68a1b7c9307709519a92c8faa627a5599f145b AS go-judge

# Debian 13 (trixie): openjdk-21 is not packaged for bookworm.
FROM debian:trixie-slim@sha256:ab3b3c8c5159eebfca4376430132d53c4d425f869c765ecbe47177a030da575d

# Pin JetBrains Kotlin compiler (no Debian package). Bump with the release tag.
ARG KOTLIN_VERSION=2.1.21
ARG KOTLIN_SHA256=1ba08a8b45da99339a0601134cc037b54cf85e9bc0edbe76dcbd27c2d684a977

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl unzip \
      gcc g++ make \
      python3 \
      nodejs \
      openjdk-21-jdk-headless \
      golang \
      sqlite3 \
      mariadb-server mariadb-client \
      rustc \
      mono-mcs mono-runtime \
      php-cli \
      ruby \
    && curl -fsSL \
         "https://github.com/JetBrains/kotlin/releases/download/v${KOTLIN_VERSION}/kotlin-compiler-${KOTLIN_VERSION}.zip" \
         -o /tmp/kotlin.zip \
    && echo "${KOTLIN_SHA256}  /tmp/kotlin.zip" | sha256sum -c - \
    && unzip -q /tmp/kotlin.zip -d /tmp \
    && mv /tmp/kotlinc /usr/share/kotlin \
    && ln -sf /usr/share/kotlin/bin/kotlinc /usr/bin/kotlinc \
    && ln -sf /usr/share/kotlin/bin/kotlin /usr/bin/kotlin \
    && mkdir -p /opt/pglite \
    && curl -fsSL "https://registry.npmjs.org/@electric-sql/pglite/-/pglite-0.6.1.tgz" -o /tmp/pglite.tgz \
    && tar -xzf /tmp/pglite.tgz --strip-components=1 -C /opt/pglite \
    && rm -f /tmp/pglite.tgz \
    && rm -rf /tmp/kotlin.zip /var/lib/apt/lists/* \
    && apt-get purge -y --auto-remove curl unzip \
    && kotlinc -version \
    && printf '[mariadbd]\ninnodb_data_file_path=ibdata1:4M:autoextend\ninnodb_log_file_size=4M\ninnodb_undo_tablespaces=0\n' > /etc/mysql/mariadb.conf.d/99-small.cnf \
    && mariadb-install-db --datadir=/opt/mysql-template --auth-root-authentication-method=normal --skip-test-db \
    && chmod -R a+rX /opt/mysql-template \
    && printf '%s\n' \
      '#!/usr/bin/env node' \
      'import { readFileSync } from "node:fs";' \
      'import { PGlite } from "/opt/pglite/dist/index.js";' \
      'const sql = readFileSync(0, "utf8");' \
      'const db = new PGlite();' \
      'const res = await db.exec(sql);' \
      'for (const r of res) {' \
      '  for (const row of r.rows || []) {' \
      '    console.log(Object.values(row).map(v => v === null ? "NULL" : String(v)).join("\t"));' \
      '  }' \
      '}' \
      'await db.close();' \
      > /usr/local/bin/ae-pg-run \
    && printf '%s\n' \
      '#!/bin/sh' \
      'set -eu' \
      'DIR="/tmp/mydata_$$"' \
      'SOCK="/tmp/mysql_$$.sock"' \
      'PID="/tmp/mysql_$$.pid"' \
      'cp -r /opt/mysql-template "$DIR"' \
      'chmod -R u+rwX "$DIR"' \
      '/usr/sbin/mariadbd --no-defaults --user=root --datadir="$DIR" --socket="$SOCK" --pid-file="$PID" --skip-networking --skip-grant-tables --innodb-flush-log-at-trx-commit=0 --sync-binlog=0 --innodb-use-native-aio=0 --innodb-buffer-pool-size=16M --performance-schema=OFF >/tmp/mysql.log 2>&1 &' \
      'cleanup() { [ -f "$PID" ] && kill "$(cat "$PID")" 2>/dev/null || true; rm -rf "$DIR" "$SOCK" "$PID"; }' \
      'trap cleanup EXIT' \
      'i=0; while [ $i -lt 50 ]; do mariadb-admin --socket="$SOCK" ping >/dev/null 2>&1 && break; i=$((i+1)); sleep 0.05; done' \
      'mariadb --socket="$SOCK" -e "CREATE DATABASE IF NOT EXISTS sandbox;"' \
      'mariadb --socket="$SOCK" -D sandbox -N -s' \
      > /usr/local/bin/ae-mysql-run \
    && chmod +x /usr/local/bin/ae-pg-run /usr/local/bin/ae-mysql-run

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
