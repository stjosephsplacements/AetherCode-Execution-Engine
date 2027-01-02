# go-judge sandbox image: C and C++ (gcc 16), C# (.NET 10), Java (Temurin 25),
# Go 1.27, Python 3.15 and JavaScript (Node 26). PostgreSQL and MySQL are not
# here: the worker's SQL runner talks to the exec-postgres and exec-mysql
# services under deploy/k8s.
#
# Every toolchain below is named in crates/ae-sandbox/src/languages.toml, and
# crates/ae-sandbox/tests/source_of_truth.rs fails if this file and that table
# disagree.
#
# Base image pinned to v1.13.0 (the version the engine is validated against).
# To update: docker pull criyle/go-judge:<new-tag> && docker inspect --format='{{.RepoDigests}}' criyle/go-judge:<new-tag>
FROM criyle/go-judge:v1.13.0@sha256:045fc695345e87aefd1aefe18f68a1b7c9307709519a92c8faa627a5599f145b AS go-judge

# Toolchains come from the vendors' official images (latest releases), copied
# under /usr/local because the sandbox only bind-mounts /usr, /bin and /lib.
FROM golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS go
FROM node:26.15.1-trixie-slim@sha256:a74d637856659a6f5bb7e8e815a0c9c0be1901711ae0d0279c1e8a53e8d0c27e AS node
FROM python:3.15.3-slim-trixie@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a AS py
FROM eclipse-temurin:25-jdk@sha256:a3004be8af9de358fb952d3535a3c3475d16d32430b9dff29f91a6fb8f9c8677 AS jdk
FROM gcc:16@sha256:e2338072078aed0635b9e06de17d9fe2692adbd6d86515523e9f7cb635dc2e34 AS gcc

# .NET 10 LTS. A C# submission is compiled by Roslyn's csc directly against the
# reference pack, so the judge needs the shared runtime, Roslyn and the pack, and
# none of MSBuild or NuGet: nothing is restored, and nothing is fetched at run
# time. Dropping the rest of the SDK is most of the size below.
FROM mcr.microsoft.com/dotnet/sdk:10.0@sha256:20ea3ff66cb468380b277c332b64cf816a385e44179a11f43fbd9385de4b0f60 AS dotnet
RUN set -eux; \
    rt=$(ls -d /usr/share/dotnet/shared/Microsoft.NETCore.App/*/ | sort -V | tail -1); \
    sdk=$(ls -d /usr/share/dotnet/sdk/*/ | sort -V | tail -1); \
    ref=$(ls -d /usr/share/dotnet/packs/Microsoft.NETCore.App.Ref/*/ | sort -V | tail -1); \
    mkdir -p /dotnet/shared/Microsoft.NETCore.App /dotnet/ref/net10.0 /dotnet/host; \
    cp -a /usr/share/dotnet/dotnet /dotnet/dotnet; \
    cp -a "$rt" /dotnet/shared/Microsoft.NETCore.App/; \
    cp -a /usr/share/dotnet/host/fxr /dotnet/host/fxr; \
    cp -a "$sdk/Roslyn/bincore" /dotnet/csc; \
    cp -a "$ref/ref/net10.0/." /dotnet/ref/net10.0/; \
    du -sh /dotnet

FROM debian:trixie-slim@sha256:ab3b3c8c5159eebfca4376430132d53c4d425f869c765ecbe47177a030da575d
COPY --from=gcc /usr/local/ /usr/local/
COPY --from=py /usr/local/ /usr/local/
COPY --from=go /usr/local/go /usr/local/go
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=jdk /opt/java/openjdk /usr/local/jdk
COPY --from=dotnet /dotnet /usr/local/dotnet
RUN apt-get update && apt-get install -y --no-install-recommends libc6-dev binutils \
 && rm -rf /var/lib/apt/lists/* \
 && echo /usr/local/lib64 > /etc/ld.so.conf.d/local.conf && echo /usr/local/lib >> /etc/ld.so.conf.d/local.conf && ldconfig \
 && for b in gcc g++ python3 node; do ln -sf /usr/local/bin/$b /usr/bin/$b; done \
 && rm -f /usr/local/bin/go /usr/local/bin/gofmt /usr/local/bin/gccgo && ln -sf /usr/local/go/bin/go /usr/bin/go \
 && ln -sf /usr/local/jdk/bin/java /usr/bin/java && ln -sf /usr/local/jdk/bin/javac /usr/bin/javac \
 && ln -sf /usr/local/dotnet/dotnet /usr/bin/dotnet \
 && for dll in /usr/local/dotnet/ref/net10.0/*.dll; do printf -- '-r:%s\n' "$dll"; done > /usr/local/lib/csc.rsp \
 && printf '%s\n' '{"runtimeOptions":{"tfm":"net10.0","rollForward":"LatestMinor","framework":{"name":"Microsoft.NETCore.App","version":"10.0.0"}}}' > /usr/local/lib/net10.runtimeconfig.json \
 && gcc --version | head -1 && python3 --version && node --version && go version && javac --version && dotnet --list-runtimes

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
