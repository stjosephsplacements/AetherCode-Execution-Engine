# Podman Deployment Guide

## Option 1: `podman-compose`
```bash
cp .env.example .env
podman-compose -f deploy/podman/podman-compose.yml up -d --build
curl -fsSL http://127.0.0.1:5100/api/v1/health
```

## Option 2: `podman kube play` (Single Pod)
```bash
podman build -t localhost/aethercode-exec-rs:latest -f Dockerfile.rs .
podman build -t localhost/aethercode-go-judge:latest ./docker/go-judge
podman kube play deploy/podman/aethercode-exec-pod.yaml
```

> **Note:** `go-judge` requires `privileged: true` (or `CAP_SYS_ADMIN` + cgroups v2 delegation) to create Linux namespaces and cgroup limits for untrusted submissions.
