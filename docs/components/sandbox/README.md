# Sandbox & Isolation (`/sandbox`)

Untrusted code is never executed inside the engine process. Every compilation and test execution is delegated to **`go-judge`**, running in an isolated container or Kubernetes DaemonSet.

## Implementations

| Stack | Client Package | Sandbox Config |
|---|---|---|
| **Go** | [`internal/sandbox/`](../../../internal/sandbox/) | [`docker/go-judge/`](../../../docker/go-judge/) |
| **Rust** | [`crates/ae-sandbox/`](../../../crates/ae-sandbox/) | [`deploy/k8s/go-judge.yaml`](../../../deploy/k8s/go-judge.yaml) |

## Isolation Controls

- **Linux Namespaces**: PID, mount, network (no outbound network access), IPC, and UTS isolation.
- **cgroups v2**: Enforces per-submission CPU time, memory limits, swap isolation, and PID caps.
- **seccomp-bpf**: Restricts syscalls available to untrusted binaries.
- **Filesystem Mount Security**: Configured via [`docker/go-judge/mount.yaml`](../../../docker/go-judge/mount.yaml). Host directories such as `/home`, `/root`, and cloud credential paths are excluded; only immutable runtime libraries are mounted read-only alongside ephemeral `tmpfs` scratch space.
- **Optional gVisor Runtime**: Hardened user-space kernel isolation documented in [GVISOR.md](../../GVISOR.md) with Kustomize overlay in [`deploy/k8s-overlays/rust-gvisor/`](../../../deploy/k8s-overlays/rust-gvisor/).

## Connection Pooling
- The sandbox HTTP client maintains persistent keep-alive connections (`TCP_NODELAY`, compression disabled for binary I/O efficiency) and enforces per-request context deadlines.
