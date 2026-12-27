# Changelog

All notable changes to this project are recorded here.

## Unreleased

### Added (macOS sandboxes)

- Apple Silicon nodes run macOS sandboxes (`vmon serve --macos-slots`, at most two per Mac) with commands, files, terminals, watches, ports and metrics as on Linux, and the network rules of Mac nodes; pause and resume stay on the same Mac
- `vmon serve --macos-memory-pause` keeps the memory of paused macOS sandboxes. It needs the Mac's screen lock turned off; without it, pauses keep the files only
- Templates start from `fromImage: "macos:<name>"`, an image made by `vmon macos-image` from an installed macOS disk, for example one with Xcode
- `runs-on: vmon-macos` runs GitHub Actions jobs on a macOS sandbox from `--ci-macos-template` (default `ci-macos`)
- Template builds on a Mac node, of Linux templates too, no longer reach private networks; `--egress-internal-allow` still opens ranges
- Sandboxes on every node can no longer reach `0.0.0.0/8` and multicast addresses, which led to the host or its network
- Dashboard: nodes show their macOS slots (used / total), and the drain dialog says that macOS sandboxes stay
- Auto-pause keeps a sandbox's files when its memory cannot be saved, instead of killing the sandbox
- A restarted node ends the build VMs its previous process left behind, and VMs whose create or resume it cut off. A restart in the middle of a pause or snapshot no longer ends the sandbox
- Sandboxes with a start and ready command are ready sooner: the ready command is checked at once and then after growing pauses, not every 2 s
- CI jobs get their full 6 hours from the start of their sandbox. Waiting for capacity no longer counts, and ends after 24 hours
- Signing `vmon` by hand on macOS now also needs the `com.apple.security.virtualization` entitlement, included in `hvf.entitlements` (`just build` applies it)
- Releases include `vmon-aarch64-apple-darwin.tar.gz`: a signed `vmon` for Apple Silicon Macs with the macOS guest agent. It needs `brew install libslirp`

### Added (vmon CI)

- GitHub Actions jobs with `runs-on: vmon-small|vmon|vmon-large|vmon-xlarge` (2/4, 4/8, 8/16, 16/32 vCPU/GiB), optionally `/from=<template>` and `/debug`, run on a fresh sandbox each: the raft leader's CI controller creates the sandbox in the team linked to the GitHub account, starts an ephemeral just-in-time runner in it as `user`, and kills it when the job ends. A failed `debug` job keeps its sandbox for 30 minutes. Unknown labels, unlinked accounts, and disallowed public-repository runs are refused with a reason. Capacity and GitHub rate limits are retried every 15 s. Lost webhooks are recovered and orphaned runners and sandboxes are reaped every minute. Jobs are capped at 6 hours (docs: Operate → CI runners)
- GitHub webhooks arrive at `POST /ci/github/webhook` on the driver's public listener, directly or through a relay, verified with whichever secret signs what vmon receives (the app's, or that of a relay that verifies and re-signs). The app may be shared with other services: other events are answered 200 and ignored, and missing app or installation permissions are listed as setup problems
- Webhook deliveries that never reached vmon, failed or answered by a relay that did not forward them, are recovered from GitHub's paginated delivery log (up to 10 pages within 24 h, at most 3 payload fetches each) and handled as if received, so a broken relay delays jobs by about a minute instead of stranding them
- Public repositories are off by default per GitHub account. `vmon admin ci public <account> on --users …` allows runs whose actor and triggering actor are both listed. A job-started hook in the runner enforces the same policy before the first step and ends the sandbox's VM when it refuses, so a disallowed job that GitHub hands to a vmon runner never runs a step (not even `if: always()` ones); the job the runner was meant for gets a new one
- CI admin API under `/admin/ci` (admin token) and `/driver/v1/ci` (cluster secret), and `vmon admin ci` (overview, `jobs`, `job`, `logs`, `repos`, `caches`, `app show|set|delete|secret`, `connect`, `link`, `unlink`, `public`, `sync`, `--json`)
- Jobs on vmon runners use a node-local GitHub Actions cache: `actions/cache`, rust-cache, `setup-*` caches, and buildx `type=gha` work unchanged while archives stay on the nodes' disks and move between nodes on demand. Scopes follow GitHub's ref rules, except that a repository's tag runs (releases and tag pushes) share one scope restored before the default branch, so a release restores what earlier releases saved; scopes are resolved from GitHub, never from the job, and confirming tag pushes needs the app's Contents: read; unused entries expire after 7 days, each repository keeps at most 50 GiB, and each node at most `--ci-cache-mb` (default 10% of the data filesystem). The `ci` template's runner is patched (pinned sha256) to use it; other results-service calls (artifacts) are forwarded to GitHub unchanged (`--ci-results-upstream`). `vmon admin ci caches [--repo]`, `caches delete <repo> [--key-prefix]`, `/admin/ci/caches…`, and a Caches tab in the dashboard
- Jobs on vmon runners get a per-repository Bazel HTTP remote cache served by their node at `$VMON_CACHE_URL/bazel` (`--remote_cache`): branch and tag jobs read and write, pull request jobs only read (uploads get 403), and a miss is looked up on the other nodes. Action cache hits are served only while the outputs they reference are stored (stale results are dropped and answered as misses), so building without the bytes is safe. It lives on the node's disk within `--ci-bazel-cache-mb` (default 5% of the data filesystem, capped at a fifth of its free space); `--ci-cache-mb`'s default is capped the same way
- A CI runner moved to another node (node drain) keeps reaching the caches at the URL it started with: every node answers on the gateway address of any lease in `--net-pool`
- Dashboard: CI section with GitHub App setup (manifest flow or an existing app), installation-to-team linking, public-repository policies, 7-day statistics, a filterable job list, job pages with history, the GitHub log, and the job's sandbox terminal, and repository eligibility
- `ci` default template (`templates/ci/`): Ubuntu 24.04 with systemd, actions/runner 2.338.2 (sha256-pinned), Docker CE with buildx and compose, gh, and the toolchains jobs would otherwise install per run: rustup with stable (clippy, rustfmt, rust-src; x86_64/aarch64 gnu and musl targets), cargo-binstall, cargo-nextest, cargo-zigbuild, cargo-audit, cargo-deny, just, mdbook, bun, uv, clang/lld, cmake/ninja, musl-tools, protoc, the aarch64 cross gcc, and Node.js 26, Go 1.27, Zig 0.16, and Python 3.12–3.14 in `/opt/hostedtoolcache` where `actions/setup-*` find them (prebuilt downloads sha256-pinned). `user` is in the `docker` and `kvm` groups. It builds at 4 vCPU / 8 GiB with a 64 GiB disk (`vmon admin set-limits system --max-disk-mb 65536` first)
- `vibemon-ci` template (`.github/vmon/vibemon_ci_template.py`, 8 vCPU / 16 GiB): vibemon's pinned nightly, a warmed Cargo registry, test assets, and a pre-built `target/` at the runner's checkout path, so CI's first `cargo check`/`clippy`/`test` is incremental
- `vmon serve --ci-template` (`VMON_CI_TEMPLATE`, default `ci`)
- Node API: `POST /node/v1/sandboxes/{id}/processes` starts a detached guest process through envd
- Driver-internal sandbox creates can override the build's vCPUs and memory: a different size cold-boots the template disk, and pauses and resumes keep the size

### Added (nested virtualization)

- Sandboxes on x86_64 nodes with nested KVM get `/dev/kvm`. The guest kernel builds KVM (Intel and AMD) in explicitly, and guests boot with `kvm.enable_virt_at_load=0`, so virtualization is on only while the guest runs VMs
- A memory pause, snapshot, fork, or migration of a sandbox that is running VMs is refused with 409 `error_code: nested_virtualization_active` instead of capturing state it cannot restore; filesystem-only pause still works

### Added

- `fromTemplate` builds store only what they change: the rootfs is a block overlay over the raw image of the first raw template in its ancestry (shared by hard link, never a chain of overlays), so a build from a large template takes the disk and copy time of its own changes, and its step cache layers do too. A build becomes a new raw image instead when it asks for a larger disk than its parent's or when its changes outweigh the image it sits on (logged in the build log; `baseBuildId` in the artifact info tells stacked builds from raw ones)
- Creates of a template larger than 8 GiB no longer wait for it to download: nodes that would have to copy more than 8 GiB of it are skipped while a node holding it has room (a node holding a `fromTemplate` build's base image counts only the overlay), and every compatible node with disk for it gets the template copied in the background when its build finishes and on creates. With no holder able to take the sandbox, placement falls back to copying during the create. Nodes predating background copies ignore the request
- Template copies between nodes are zstd-compressed on the wire when both nodes support it (older nodes keep sending and receiving them uncompressed), and a node that already holds the raw image a stacked `fromTemplate` build sits on reuses it instead of downloading it again
- `k3s` default template (`templates/k3s/`, 2 vCPU / 2 GiB): Ubuntu 24.04 with systemd and k3s v1.37.2+k3s1 (sha256-pinned), snapshotted once the node is Ready and CoreDNS, local-path-provisioner, metrics-server and Traefik are up, so a sandbox starts with a working cluster and `kubectl` (`KUBECONFIG` preset) answers in its first command. The node IP lives on a dummy interface, so forks keep a working cluster when their eth0 address differs from the build's
- `vmon serve --guest-dns <IP>[,<IP>…]` (`VMON_GUEST_DNS`, node role) sets the DNS resolvers handed to Linux TAP guests, so a split-horizon LAN resolver can answer internal names (default `8.8.8.8,1.1.1.1`, unchanged). One to three distinct IPv4 addresses; a resolver in an always-denied private range must also be listed in `--egress-internal-allow`, which exempts it on every port. A policy with `allowOut` domains implicitly allows the configured resolvers instead of `8.8.8.8`. On user-mode networking (macOS) the flag logs a warning and is ignored

### Fixed

- A pause whose reply never reaches the driver (a broken connection, a driver restart, or more than 5 minutes of saving memory) is recorded once the node completes it. Before, the sandbox was reported as running while it was paused, nothing resumed it, and its timeout could kill it. An automatic pause that its node does not answer or is too busy for is tried again instead of ending the sandbox
- CI jobs only ever run in a sandbox of the team they belong to, and sandboxes created through the API can no longer carry `vmon.ci.*` metadata, which marks a CI job's sandbox
- Template builds fail when their VM ends other than by the guest's own shutdown, instead of keeping a disk that may lack writes
- Relative `--data-dir` and `--run-dir` paths are resolved at start
- Template builds and cold boots fail when the start command exits non-zero while the ready command (or the default `sleep 20`) still runs. Before, only a failure ahead of a check was noticed
- A second `vmon serve` on the same data directory waits up to 15 s for the first to exit, then refuses to start. Before, both ran under one node ID and could end each other's sandboxes
- A restarted node ends only leftover VMs it launched itself, so nodes can share a `--run-dir`, and leaves a sandbox alone whose `meta.json` it cannot read
- GPUs of VMs that a node restart cut off while they booted are quarantined, like those of other unclean exits
- Linux sandboxes on a Mac get the network rules of an upgraded node when it adopts them, not only after their next resume
- Creates and resumes may take 8 minutes instead of 5
- Dependencies: upgraded `serde_json` to 1.0.157, `url` to 2.5.9, `quinn-udp` to 0.5.16, and `rustix` to 1.1.7 past new RustSec advisories (RUSTSEC-2026-0486, -0538, -0592, -0649, -0650, -0659), and replaced the yanked `pin-project-lite` 0.2.17
- Peers can fetch a large build whose artifact manifest the holder has not hashed yet: hashing keeps going when the requesting peer gives up after 30 s, instead of starting over with every request and never finishing
- Regenerating a template snapshot on a node of another CPU type no longer rewrites the template's raw disk image in place, which broke sandboxes and paused sandboxes whose disks sit on that image; the regenerated boot writes to an overlay over it
- Placement spreads sandboxes over the cluster by each node's advertised `--max-vcpus` and `--max-memory-mb` instead of its overcommitted ceilings, and a node holding the template stops winning once it has handed out its cores or memory: before, every CI job of a release landed on the largest node, overloading it while the others sat idle. A burst of creates also counts the sandboxes the driver just placed, which the nodes' gossiped usage shows only seconds later
- Sandboxes whose memory briefly peaks past their size slow down instead of having processes OOM-killed (for example two large `rustc` processes at once in a `vmon-large` CI job): the guest agent swaps to a zram device as large as the sandbox's RAM, whose compressed pages may take up to half of it, so a 16 GiB sandbox holds roughly 24–28 GiB of typical build memory. Nothing extra is committed on the host. Templates get it when rebuilt on a node with the new agent
- Template build steps run at the build's `cpuCount` and `memoryMB` (at least 2 vCPUs and 1 GiB). Before, every step ran in a 2 vCPU / 1 GiB VM whatever the build asked for, so memory-heavy steps such as `cargo install` were killed by the guest's OOM killer
- On AMD, pause, snapshot, fork, and migration succeed while the guest has AMD-V enabled but no nested VM running (for example a guest kernel that enables it at boot): `VM_HSAVE_PA` is saved with the vCPU state. A running nested VM, and VMXON on Intel, are still refused. The VMM integration tests boot their guests with `kvm.enable_virt_at_load=0`, so they pass when run inside a sandbox
- Snapshots save and restore `IA32_FEATURE_CONTROL`, so VMs start in sandboxes forked from a template snapshot on Intel hosts. Before, the guest kernel crashed (`kvm_spurious_fault`) at the first vCPU; rebuild x86_64 templates captured by earlier releases before using `/dev/kvm` in them (on AMD such sandboxes stopped)
- Dashboard: empty states in flush cards keep their bottom padding
- Restarting a Linux node (`systemctl restart vmon`) keeps its running sandboxes: shutdown no longer deletes their TAPs, so the VMMs keep their network and the next start adopts them. Before, every running sandbox ended with `virtio-net backend read failed: File descriptor in bad state`
- A second `vmon serve` with TAP networking on a host (a test stack beside a production node) refuses to start instead of deleting the running node's TAPs as leftovers, which cut its sandboxes off and broke its ready TAP pool. The startup sweep also leaves alone any TAP a VMM still holds open

## 0.4.1

### Added

- `vmon admin delete-team <TEAM>` and `DELETE /admin/teams/{teamID}` delete a team with its API keys, templates, volumes and their data, secrets, webhooks, and memberships, and free its slug. They refuse, naming them, while the team has running or paused sandboxes or unfinished builds, and for system teams; `--force` (`?force=true`) kills and cancels them first. `vmon admin` runs the delete on the driver it reaches, through the new cluster-listener route `DELETE /driver/v1/teams/{team}` (cluster-secret bearer)
- `vmon admin create-team --if-missing` returns the team already holding the name's slug unchanged instead of creating `<slug>-2`, so automation can rerun it

### Fixed

- With `--vmm-user`, VMMs start again. The node chowned each VM's run directory to the drop uid, but the VMM binds its control and agent sockets there as root before dropping privileges and refuses a socket directory it does not own, so every sandbox create and template build failed with `control socket parent … is owned by uid <vmm-user>, expected uid 0`. The run directory now stays root-owned. Template builds then failed with `opening disk …/rootfs.ext4: Permission denied`, because a build VM's root filesystem stayed root-owned; the node now hands it to the drop uid as well
- Dependencies: upgraded `zstd` to 0.14 (with `zstd-safe` 8.2 and `zstd-sys` 2.1.2), `rustls-webpki` to 0.103.16, `webpki-roots` to 1.0.11, and `tokio` to 1.54.1 past new RustSec advisories (RUSTSEC-2026-0381, -0382, -0386, -0391, -0395 to -0406, -0410), and replaced the yanked `chacha20` 0.10.1 and `spin` 0.9.8. envd registers its pty and inotify descriptors through tokio's `AsyncFd::register`, which replaces the unsound `AsyncFd::new` (RUSTSEC-2026-0386)
- A sandbox running on a node without its template build (resumed off its holder from the object store, or adopted in a handover) no longer loses its paused state: every pause now carries the build's kernel `init=` as `paused/<id>/boot-init.json`. Before, its next filesystem-only, GPU, or `memory: false` resume answered 404 and the driver marked the sandbox killed, and its pauses stopped uploading to the object store
- Snapshot templates (`POST /sandboxes/{id}/snapshots`, fork) keep the source template's start and ready commands and agent digest. Before, cold boots from a snapshot and the memory snapshot regenerated for filesystem snapshots or other CPU baselines skipped the template's service, `fromTemplate` builds on a snapshot inherited no start command, and every such build refreshed the guest agent
- envd releases a process's pid file descriptor when the process exits. Before, every command started with a timeout (the SDK sends one on every command; 60 s by default) kept its pidfd open until that timeout elapsed and through the 30 s exit retention, so a sandbox running short commands faster than about 1,000 per timeout exhausted envd's 1024-descriptor limit and every new command failed with `No file descriptors available (os error 24)`

## 0.4.0

### Added (multi-address membership)

- Every member advertises all of its reachable IPs (every up interface address except loopback, link-local, and container/VM bridges such as `docker0`, `veth*`, `vmon*`; default-route IP first), re-advertised when interfaces change, plus its host name
- Each process ranks a peer's addresses LAN-first (own subnet, then other private space, then overlays such as Tailscale/CGNAT, then public) and reaches it through the best one that answers: probes fail over to another advertised address instead of suspecting the member, and move back once the better address answers again. Driver→node calls, node→node artifact and file transfers (the fetching node resolves sources itself), KV forwarding, and raft RPCs all use the local route
- Dashboard: nodes are titled by host name (id kept as secondary text), the Host card shows the CPU model and every address with the current route marked, and the CPU baseline is no longer shown; E2B `machineInfo.cpuModel`/`cpuModelName` carry the CPU model instead of the baseline

### Added (NVIDIA GPU guest driver)

- Guest kernel: loadable module support (unsigned, no usermode `modprobe`, everything else still built in) plus what NVIDIA's open kernel modules need (MSI/MSI-X, firmware loading, MMU notifiers, dma-buf, DMI, PAT)
- `just gpu-driver` / `kernel/build.sh --nvidia`: builds the NVIDIA GPU driver bundle `target/kernel/vmon-nvidia-<arch>/` (driver 615.71.09, sha256-pinned installer): open kernel modules built against the vmon kernel, GSP firmware, CUDA driver libraries, and `nvidia-smi`
- vmon-agent loads the bundle in guests with an NVIDIA GPU before envd serves (virtio-fs tag `vmon_gpu` at `/run/vmon/gpu`, `finit_module`, `/dev/nvidia*`, `ldconfig`, tools in `/usr/bin`), and GC4 `gpu_release` (also run on `poweroff`) unloads it so the GPU's GSP firmware stops before the VM is torn down

### Added (GPU sandboxes)

- Sandboxes request NVIDIA GPUs with `metadata["vmon.gpus"] = "<0-8>"` (stock E2B SDKs), which overrides the template default from its environment variable `VMON_GPUS`; placement only picks nodes with enough free assignable GPUs (`sandbox_no_compatible_node` when no node has that many, `sandbox_capacity_unavailable` while they are held), and the count is stored per sandbox and sent to the node on create and resume
- GPU sandboxes always cold-boot; pauses (API and `autoPause`) and snapshots of a GPU sandbox are filesystem-only, resumes boot the disk again with GPUs re-reserved, and migration refuses them
- Nodes discover host NVIDIA GPUs (whole GPUs on `vfio-pci` and SR-IOV vGPU VFs with a profile) every 5 s and publish each with its model, holder, and the reason it cannot be assigned (not on `vfio-pci`, IOMMU group, VFIO cdev, `/dev/iommu`, missing or mismatched guest driver bundle, unsupported host); `vmon serve --gpu-driver` / `VMON_GPU_DRIVER` points at the guest driver bundle (default `vmon-nvidia-<arch>/` next to `vmon`, else `target/kernel/` in a dev tree)
- Nodes reserve GPUs all-or-nothing per create/resume (`busy` when too few are free), pass them to the VMM with a stable per-sandbox VM UUID, re-reserve them for VMMs adopted after a node restart, and answer `gpu_memory_snapshot` to memory pauses and snapshots of GPU sandboxes. Before a GPU VM stops the node has the guest unload its driver; a GPU whose VM exited without that is quarantined ("needs host reboot") until the host reboots, persisted across node restarts
- Cold boots (GPU sandboxes, volume mounts, filesystem-only resumes, templates without a usable snapshot) now run the template's start command and wait for its ready command after envd `/init`, as the template snapshot does
- Dashboard: GPU column on Nodes (free / total), a GPUs card on each node (model, PCI address, free / in use by a sandbox / problem), and the GPU count on sandbox pages; `GET /admin/cluster` lists `node.gpus` and `GET /admin/sandboxes` adds `gpus`
- `cuda` default template (`nvidia/cuda:13.0.3-runtime-ubuntu24.04`, python3 + pip, `VMON_GPUS=1`, `vmon-gpu-check`) and an operator guide for GPU hosts (docs: Operate → GPUs)

### Added (admin dashboard)

- Admin dashboard at `/dashboard/` on the driver's public listeners (`/` redirects there), signed in with `--admin-token`: fleet capacity and activity charts, cluster members, every team's sandboxes with an in-browser terminal (PTY login shell over envd), file browser (preview, upload, download, rename, delete), metrics, and logs, plus create, pause, resume, kill, timeouts, node draining, and team-wide kills; built from `ui/` with `just ui` and embedded in the binary
- Admin API extensions behind `X-Admin-Token`: `GET /admin/cluster` (members, raft view, node capacity and status, and a 1 h in-memory fleet history sampled every 5 s), `GET /admin/teams` (limits and running/paused counts), and `GET /admin/sandboxes` (every team's sandboxes with team and node, filterable by `state`, `team`, and `id`, paginated)

### Added (S3 filesystems)

- S3-backed filesystems: bring-your-own-bucket mounts (`vmonS3Mounts` on `POST /sandboxes` and `/v2/sandboxes`, modes `ro`, `overlay`, `writeback`, inline or team-secret credentials) and, with `--object-store`, E2B volumes stored under `volumes/<id>/` in the object store, mountable on any node, with the volume-content API served from S3
- Writable VMM remote virtio-fs (`--remote-fs TAG:SOCK:rw`): create, write, setattr, sync, unlink, rmdir, and rename forwarded to the host proxy; read-only devices are unchanged
- `vmon serve --s3-mounts-allow-private` lets S3 mount endpoints resolve to private or loopback addresses

### Breaking Changes

- `vmon serve --cluster-advertise` and `--gossip-advertise` are replaced by `--advertise <IP>[,<IP>…]` (`VMON_ADVERTISE`); by default every eligible interface IP is advertised, or the listeners' IP when they bind a specific one
- Gossip packets are now `VG2` (a member update carries all of its addresses): members of earlier releases cannot gossip with this one, so every process of a cluster must be upgraded together. `MemberMeta.cluster_url` is replaced by `hostname` + `cluster_port`, and node API source lists (`artifactSources`, `fileSources`, parent build sources) carry node ids instead of URLs
- Whole-GPU hosts must load `vfio-pci` with `disable_idle_d3=1`; nodes report whole GPUs as unassignable otherwise (on an RTX 5070, reopening a GPU that idled in D3hot after a sandbox hung the host)
- Replaced the `vmond` server, its gRPC/WebSocket API, the Python/TypeScript/Go SDKs, the web UI, the mesh/orchestration layer, and the deployment stacks with an E2B-compatible platform; the official E2B SDKs and `e2b` CLI are now the clients
- Removed the `vmon run/snapshot/restore/fork/…` user CLI; `vmon` now has `serve`, `admin`, and `vmm`
- Snapshot format version is 4 (HVF vCPU state records the frozen guest counter); v3 snapshots are rejected with recapture required, so existing templates must be rebuilt
- Drivers keep all durable state (teams, users, API keys, refresh tokens, templates, aliases, tags, builds and build logs, sandboxes, events, webhooks and deliveries, secrets, volumes) in the raft-replicated cluster KV under `db/…` keys, stored in `<data-dir>/raft/` on every driver; MySQL is no longer used. `--mysql-url`/`VMON_MYSQL_URL` are gone from `vmon serve` and `vmon admin`, as are `just mysql`, `just test-db`, and `VMON_MYSQL_TEST_URL` (`just test` runs the driver store tests). No migration from an existing MySQL database is provided: a cluster starts with empty state
- `vmon admin` now talks to a running driver's cluster listener (`--cluster-url`, `VMON_CLUSTER_URL`, default `http://127.0.0.1:7947`, comma-separated for failover) with the cluster secret, so it needs a started driver
- Sandbox events, webhook deliveries, and build logs are stored in a raft-replicated on-disk journal (`<data-dir>/raft/journal/`) instead of the in-memory KV and expire after 30 days; webhook payloads advertise `events_ttl_days: 30`. Records of killed sandboxes expire after 7 days
- Drivers on openraft 0.10 cannot replicate with drivers of earlier releases (openraft 0.9): snapshots are now sent whole in one request instead of 0.9's chunked `InstallSnapshotRequest`, and new `Command::Txns` log entries do not decode in earlier releases. Upgrade a multi-driver cluster by stopping every driver and starting them all on the new version; `<data-dir>/raft/` stays valid, but a data dir written by this release cannot be opened by an earlier one
- The KV write endpoint is `POST /cluster/v1/kv/txns` with a list of txns (was `/kv/txn` with one), so node-only processes must run the same release as the drivers

### Added

- Offline sandbox migration: `POST /admin/sandboxes/{sandboxID}/migrate` (optional `{"nodeID"}`) moves a running sandbox, or a paused one held only on its node, to another node with the same ID, guest processes, memory, and disk. The source pauses it locally, the target pulls the paused state straight from the source node (sparse, digest-verified, template files linked instead of copied) and resumes it, then route and record move in one transaction fenced on the sandbox lock; a failure resumes it on the source. Placement for migrations also matches the source's hypervisor backend and CPU baseline
- Setting a node to `draining` (`POST /nodes/{nodeID}`) now evacuates it: the raft leader migrates its running sandboxes (more than 60 s left, two at a time per node) and node-local paused sandboxes to compatible nodes, retrying failures after a minute; in-flight ingress connections drop, new ones reach the target. A migration whose driver died is recovered on its source instead of killed
- `vmon vmm --vfio-gpu` passes through whole NVIDIA GPUs (display-class functions bound to `vfio-pci` with a viable IOMMU group; companion functions such as HDMI audio are not presented) in addition to SR-IOV vGPU VFs. 64-bit BARs are placed in the high MMIO aperture; I/O BARs, the expansion ROM, the INTx pin, the PM capability, and the SR-IOV/ARI/Resizable BAR/AER extended capabilities are hidden from the guest; per-vector MSI masking is emulated; `RLIMIT_MEMLOCK` is lifted before the sandbox drops privileges so iommufd can pin guest RAM
- Added automated journal gap-filling to restore missing event records after snapshot installations
- `vmon serve --kv-resp-listen` serves the cluster KV over the Redis protocol (RESP2: `AUTH` with the cluster secret, `PING`, `QUIT`, `GET`, `SET` with `NX`/`XX`/`EX`/`PX`, `DEL`, `EXISTS`), so `redis-cli` and `redis-benchmark` work against it; consecutive pipelined writes commit as one raft entry
- `Kv::txns` commits several transactions as one raft entry, in order, all or none (`DEL` of several keys and pipelined RESP writes use it)
- Lazy cross-node resume (`vmon serve --lazy-resume`, default on): a node
  resuming another node's paused sandbox from the object store boots it
  without downloading the rootfs — the VMM fetches 1 MiB block-image frames
  on first touch — and, on Linux, pages guest RAM in through
  `--remote-page-url` from a loopback page server. Re-pausing materializes the
  disk; any lazy failure falls back to the full download.
- `vmon vmm --rootfs-remote-*` (lazy remote rootfs) now works on macOS; the
  block-image format is `vmm::block_image` (frames carry zstd checksums), and
  `disk_snapshot` of a remote disk writes the whole guest-visible disk.
- `vmon vmm --restore --remote-page-url` accepts delta snapshots (the page
  source serves the reconstructed RAM).
- Added the documentation site (`docs/`, mdBook): quickstart, installation, client setup, concepts, operator guides, `vmon serve`/`vmon admin` references, and contributor docs for the E2B-compatible platform. The E2B compatibility matrix and the cluster verification guide moved into it (`docs/src/reference/e2b-compat.md`, `docs/src/develop/cluster-verification.md`)
- Added `vmon serve --role node,driver`: one binary runs the node role, the driver role, or both, discovering peers through gossip (`--join`)
- Added `vmon-cluster`: an in-house SWIM gossip memberlist with authenticated packets and a raft-replicated KV store (openraft) with transactions, TTLs, watches, and leader-confirmed bootstrap and membership driven by gossip
- Added `vmon-driver`: the E2B REST API (sandboxes, snapshots, fork, templates and v2 builds, tags and aliases, volumes and volume content, secrets, teams, API keys, events, webhooks, admin, nodes), persistence in the raft KV, the scheduler, the sandbox lifecycle with auto-pause and auto-resume, the leader-only reaper and reconciler, the build supervisor, CLI login, and sandbox ingress (`<port>-<id>.<domain>` or `E2b-Sandbox-*` headers, TLS with h2, WebSocket passthrough, traffic tokens, masked hosts, HTTPS guest ports)
- Added the `vmon-node` runtime: `vmon vmm` launch/fork/restore, GC4 host client with flow-controlled TCP tunnels, sandbox create/pause/resume/kill/snapshot-as-build, restart recovery, Linux TAP networking, envd metrics/log history, volumes and volume-content API, and build file-context storage behind `/node/v1`
- Added template builds on nodes: a native OCI registry client (Docker Hub, ECR, GCR auth), in-guest layer unpacking, upstream-equivalent provisioning (systemd/OpenRC, user `user`, envd service), v2 build steps with a chained step cache, start/ready commands, snapshot capture, and extent-aware peer artifact transfer
- Added egress enforcement: a transparent proxy on Linux (CIDR/domain rules, SOCKS5 upstreams, HTTPS header rules) and an in-VMM user-net filter on macOS (`--user-net-policy`, live `set_net_policy`, DNS-learned domains)
- Added an envd reimplementation to `vmon-agent` (Connect process/filesystem services, `/files`, `/init`, `/envs`, `/metrics`, pause hooks; reports envd 0.6.6), GC4 tunnels, OCI unpack, and provisioning ops
- Added `vmon admin` for teams, system teams, users, API keys, and limits
- Added the vmon guest kernel (`kernel/`, `just kernel`) with netfilter, IPv6, cgroup v2, overlay, and NFS support; nodes prefer it over the cloud-hypervisor download
- Added default templates (`base`, `code-interpreter-v1`, `desktop`, `mcp-gateway`) under `templates/` with `just templates`, published by a system team so unqualified aliases resolve for every team
- Added `e2e/`, which runs the upstream E2B Python and JS SDK suites against a live server (`just e2e`), and `tests/cluster.rs` for distributed failover (`just cluster-e2e`)
- Added `vmon serve --registry-mirror <url>` (`VMON_REGISTRY_MIRROR`, e.g. `https://mirror.gcr.io`): a Docker Hub pull-through mirror tried first for anonymous `docker.io` base images, falling back to Docker Hub
- Added portable paused sandboxes (`vmon serve --object-store s3://bucket/prefix` or `https://endpoint/bucket/prefix`, `VMON_OBJECT_STORE`): a committed pause uploads its memory snapshot and disk to S3-compatible storage in the background, and `connect`/resume continues it on any compatible node when its own node is gone (rootfs-only cold boot across CPU baselines); kill removes the stored state
- With `--object-store`, template builds are published to the object store after they finish, so sandboxes can be created, and paused forks resumed, after every node holding a template is gone; deleting a template removes its published artifacts
- Added `vmon_cloud::s3`, an async SigV4 S3 client (path-style and virtual-hosted endpoints, ranged reads, conditional and multipart uploads, listings, copies, pre-signed URLs) with an in-process fake server for tests
- A sandbox's envd access token (`X-Access-Token`) now authorizes `GET /sandboxes/{id}`, `POST /sandboxes/{id}/timeout` and `POST /sandboxes/{id}/refreshes` for that same sandbox only, so a guest can keep itself alive without team credentials
- Added the `ubuntu-systemd` reference template: stock Ubuntu 24.04 with systemd as PID 1, an enabled probe unit, and a start command captured in the snapshot

### Security

- Restored sandboxes (template forks, resumes, and the source of a snapshot) get 64 bytes of fresh host entropy and a kernel CRNG reseed before envd starts, so forks of one memory snapshot no longer share early kernel randomness

### Changed

- Migrated events, deliveries, and build logs to journal streams for persistent, append-only history and improved pagination stability
- Updated delivery API cursors to support sequence-based journal pagination
- Increased lifecycle event and webhook delivery retention from 7 days to 30 days
- Disk overlays (`--disk-overlay-of`) on Linux and macOS are now block-level copy-on-write overlays over a hard-linked raw base (`<rootfs>.base`), so sandbox create, kill, pause, resume, and fork no longer copy the template rootfs on filesystems without reflinks (ext4); overlay clones reflink when possible and otherwise copy only written extents, and guest flushes on these VM-private overlays no longer fsync the host
- Template builds resolve image tags with `HEAD` (not counted against Docker Hub pull limits) and serve manifests and image configs from a content-addressed cache, so rebuilding from a cached image no longer re-downloads manifests; registry rate limits (HTTP 429) now fail with the registry's message and `Retry-After`
- Image layer downloads retry transient failures and resume interrupted transfers with HTTP `Range`
- Sandbox pause writes guest RAM as a delta against the snapshot the sandbox was forked from (hard-linked as its RAM base; candidates from `/proc/self/pagemap` private copies, verified against the base) and tears down the VMM and network after replying, cutting pause from ~0.5–1 s to tens of milliseconds; `--fork-from` now accepts such delta snapshots, so resume keeps sharing the template's page cache
- Linux nodes keep a pool of pre-created TAPs (one per boot slot, up to 32) that creates and resumes take instead of creating a TAP and its NAT rules on the request path; released TAPs are recycled, and idle ones are removed on shutdown and on the next start
- Pooled TAPs carry their egress hooks (proxy `REDIRECT`, `INPUT` rules, IPv6 drops) from creation with policy chains closed until a sandbox attaches; attach is one add-only `iptables-restore` that runs while the guest configures its network, detach resets the chains to closed in the background, and the hooks go only when the TAP is torn down. Released TAPs return to the pool up to twice its target, so a create/kill cycle no longer sets up and tears down a TAP. Template-build VMs get a fresh TAP without egress hooks
- Raft KV writes do one `fdatasync` instead of three: the committed index is no longer fsync'd (openraft re-learns a stale or torn one)
- The raft KV runs on openraft `0.10.0-alpha.37` (was 0.9.25), which batches the log appends of concurrent writes into one storage write (one `fdatasync` for the batch); log appends no longer clone each entry and reuse one encode buffer. Existing `<data-dir>/raft/` directories open and replay unchanged
- TAP networking and egress enforcement install and remove each sandbox's iptables rules in one `iptables-restore` transaction per table instead of one process per rule, so creates and background kill teardown no longer contend on the xtables lock
- Sandbox RAM restored from a snapshot (create, resume, fork) is backed by 2 MiB hugetlb pages when the host's pool has room (`vmon serve --hugepage-pool-mb`, `VMON_HUGEPAGE_POOL_MB`), filled lazily from the memory file through userfaultfd and write-tracked for pause deltas; this removes ~2000 first-touch page faults after restore, so the first command after create takes about as long as later ones (~4.5 ms instead of ~23 ms under nested KVM; resume to first command ~25 ms faster). It costs page-cache sharing between sandboxes (each reserves its RAM in huge pages), ~150 ms per fork, and ~12 ms per pause. Hosts without huge pages keep the page-cache-shared 4 KiB mapping
- envd remounts cgroup v2 with `favordynmods`, so moving a new process into its workload cgroup no longer waits for an RCU grace period after the guest idled (~15–20 ms off the first command after create or after idle)
- Agent and envd log lines go to a dedicated `vmon.log` virtio-console port that the VMM appends to `console.log`, instead of the UART (one VM exit per byte, ~400 per envd command)
- GC4 (agent channel and sandbox tunnels) moved from the `hvc0` tty to a dedicated multiport virtio-console port `vmon.gc4` with suppressed RX doorbells, a 1 MiB tunnel window, and 64 KiB tunnel frames: 64 MiB `files.write` uploads go from ~50 MB/s to ~350–700 MB/s (first upload into fresh guest memory ~150 MB/s), and the tty's poll backoff that stretched uploads by seconds is gone. Snapshots captured before keep the legacy `hvc0` console
- Sandbox kill replies once the VMM is SIGKILLed and the route is gone (one compare-and-delete instead of four KV writes); reaping, egress rules, TAP, and disk removal finish in the background, cutting `DELETE /sandboxes/{id}` from ~130–170 ms to ~7–10 ms

### Fixed

- Fixed `just serve` handing out template-file upload URLs on the host's outbound address while listening on loopback: the recipe now passes `--public-url http://127.0.0.1:3000`
- Fixed `autoResume` sandboxes waking up right after a pause while a client held an open stream (e.g. a background command): the stream's failure made the SDKs health-check envd through the ingress, which resumed the sandbox. Ingress now holds a response whose upstream breaks while its sandbox is pausing or paused, reporting the failure once the sandbox runs again, is killed, or after 620 s
- Fixed `just kernel` on macOS failing in its build container: the kernel's BTF tooling needs `python3`, which the container now installs and `kernel/build.sh` checks for
- Fixed the five `/clusters/{clusterID}/rigs…` admin operations answering 404: they now check the admin token and answer the spec's `501 Not implemented by this deployment`
- Fixed the release binary tarball shipping the guest agent as `vmon-agent`, a name nodes never look up: it is now `vmon-agent-<arch>`, like the guest-assets tarball
- Fixed misleading CLI help: `vmon admin block` (blocked teams can still read), `vmon admin set-limits` (omitted flags keep their values), `vmon serve --net user` (rejected on Linux), and `vmon vmm --remote-page-url` (no mesh)
- Fixed recycled TAP leases keeping the previous sandbox's conntrack entries (NAT mappings, `ESTABLISHED` UDP state) for the next sandbox on the same address: guest flows carry a per-lease connection mark and are flushed through ctnetlink (no conntrack-tools) before the lease is reused or freed
- Fixed a guest reaching the network unfiltered between VM start and egress attach (resumed sandboxes run user code in that window): TAP policy chains are closed until the sandbox's policy is in place
- Fixed ~40 ms added to every SDK call routed through the cluster listener (envd commands, file reads): its accepted sockets lacked `TCP_NODELAY`, so multi-segment responses waited on Nagle and delayed ACKs; gossip push-pull sockets now set it too
- Fixed HVF forks and resumes that intermittently never answered the guest agent: pauses no longer capture a vCPU inside a guest interrupt handler, whose restored GIC priority could stay stuck and block every later device interrupt
- Fixed multi-vCPU HVF forks and restores that intermittently wedged (NETDEV WATCHDOG on `eth0`, dead guest agent, `vm … failed to start`): vCPUs are now created in id order, because Hypervisor.framework keys each vCPU's GIC state in a snapshot by creation order and concurrent creation handed pending IPIs and active interrupts to the wrong vCPU on restore
- Fixed the HVF guest clock jumping forward by the whole time between snapshot and restore (instant guest timeouts, RCU stalls, systemd watchdog kills): every vCPU now shares one guest counter that stops while paused and resumes from the captured value
- Fixed hidden fork templates and their builds (rootfs and memory snapshot) never being deleted: a fork retires its template once its children start (or the fork fails), artifact GC reclaims the build when no running or paused child uses it, and the template and build rows are then removed
- Fixed creates, forks, and resumes stranding admission slots, transitional routes, or VMs when they failed midway or the client disconnected: lifecycle operations now finish in their own task, every create failure after admission rolls back, the reaper ends sandboxes a dead driver left mid-transition, and the reconciler kills copies of a VM on nodes other than its route's
- Fixed a sandbox whose VMM exited on its own (guest poweroff, crash) staying listed on its node: its cleanup cancelled itself
- Fixed a resume whose reply was lost (timeout) after the node resumed the sandbox: the driver dropped the route and the reconciler killed the VM along with its paused state; failed resumes now check the node, and the reconciler re-pauses a running VM whose row is paused instead of killing it
- Fixed the API key `last_used_at` stamp rewriting the shared key row on every auth cache fill and piling up lock waits under disk pressure: it is written at most once a minute per key, with at most one write in flight per driver
- Fixed sandbox creates, and every other raft KV write (build leases, sandbox locks), stalling for 30–80 s on a disk busy with template builds: each raft log append fsynced a growing `raft/log.bin`, which on ext4 waits for a journal commit that first flushes every other file's new data. The log now lives in two preallocated, zero-filled slot files (`raft/log.0`, `raft/log.1`) whose appends overwrite in place, the committed index is overwritten in place in `raft/committed.bin`, and an existing `log.bin` is migrated on start
- Fixed concurrent creates from one template queueing behind each other's `spawnCount` update (up to 46 s for eight creates under I/O load): spawn counts are kept in memory and written by a background task, one update per template at a time, retried after failures and flushed on shutdown
- Fixed node-side sandbox creates waiting for an fsync of the sandbox's `meta.json`: a create writes it without fsync, and sandbox directories without readable metadata are deleted after the 7-day retention
- Fixed build supervision on a driver whose raft commits stall: lease renewal no longer waits behind slow polls, and a lease that lapsed is re-taken instead of being treated as a takeover by another driver (which stopped supervision and logged `build lease taken over by another driver` on single-driver setups)
- Fixed builds failing with `build status polling timed out` after waiting in a busy node's `--max-builds` queue: the 1 h limit now starts when the builder starts the build
- Fixed the reconciler killing sandboxes whose create was still booting when raft or disk stalls delayed the sandbox lock's renewal: lock renewals are scheduled from the proposal time and re-take a lapsed lock, and a running route is only declared lost two minutes after its sandbox started
- Fixed sandbox reconciliation under store stalls: a sandbox whose repair fails no longer aborts the pass, rows already marked killed by an in-flight kill are not rewritten, and the reaper no longer waits behind a stalled reconciliation pass
- Fixed template builds failing with `capturing the template snapshot: vmm snapshot: internal: control reply timed out after 60s` when the host disk was busy: the VMM answered a control request still running after 60 s with an error but kept running it, so the snapshot could still be published and requests queued behind it still ran later. The VMM now withdraws only requests it has not started within 60 s (`busy`, never run) and answers a started one when it finishes; the node waits for a snapshot as long as the VMM writes it, and a sandbox kill no longer waits behind such a snapshot (it kills the VMM first)
- Fixed template builds failing with `booting the template VM: … failed to start` (`agent hello: no reply within 30s`) when a systemd guest booted slowly on a busy host: the guest agent `hello` used the fixed 30 s request timeout, which capped every VM's ready budget (template VM 5 min, sandboxes 1 min) at 30 s; it now gets the caller's whole budget
- Fixed template builds from end-of-life Debian images (Debian 11 after its August 2026 EOL) failing in `base` with `404 Not Found` on `debian-security` packages and `provisioning failed with exit code 100`: when the apt install fails on sources using `deb.debian.org`/`security.debian.org`, provisioning switches them to `archive.debian.org` and retries once
- Fixed the build step cache growing without bound (179 GB on a busy node): besides the 48-layer limit it now caps the disk its layers occupy (`vmon serve --step-cache-mb`, default 10% of the data directory's filesystem, counting allocated blocks) and evicts the least recently used layers; a layer being restored is never evicted or replaced underneath the build
- Fixed cancelled or timed-out builds leaving multi-GB staging directories in `cache/steps/` that eviction never removed: a step-cache store finishes and cleans up on its own, and leftovers of a node restart are removed at startup
- Fixed builds cut off by a node restart keeping their partial rootfs and snapshot until their template was deleted; at startup the node keeps only their logs and removes leftovers of interrupted artifact deletions and peer fetches
- Fixed artifact GC deleting a build directory while a build of that ID was still running on the node, and keeping the build's log open afterwards: `DELETE /node/v1/artifacts/{id}` now cancels and waits for the build first
- Fixed cancelling a build while its VM was booting leaking the `vmon vmm` process (with its deleted rootfs) for up to the 3-hour build-VM deadline

## 0.3.2

### Fixed

- Fixed the /30 lease allocator re-issuing subnet blocks still claimed by crash-orphaned TAP interfaces, which black-holed guest return traffic

## 0.3.1

### Added

- Added `vmon serve` self-hosting of the privileged Linux network broker when it runs with net-admin, removing the separately managed `vmon net-broker` requirement for TAP networking

## 0.3.0

### Breaking Changes

- Removed support for `vmon+unix://` DSN transport in the TypeScript SDK
- Replaced `value` fields in `CreateCallRequest` with structured `payload` unions
- Removed raw TCP transport; HTTP gateway is the only supported remote protocol
- Removed `mesh.json` client configuration; named contexts are now required
- Removed legacy snapshot format support (v1/v2); existing snapshots must be recaptured
- Replaced container engine dependencies with daemonless OCI tools (`skopeo`/`umoci`)
- Renamed hypervisor binary from `vmon` to `vmm` (internal-only naming resolution)
- Reorganized Python package layout for `vmon.server` components
- Removed support for raw TCP transport (`VMON_REMOTE`/`VMON_DAEMON_TCP`) in favor of HTTP gateways
- Dropped fallback to `mesh.json` client configuration files
- Replaced `docker`/`podman` with `skopeo`/`umoci` and `buildah`/`buildx` requirements
- Removed the raw remote-daemon TCP transport: `VMON_REMOTE` (client) and `VMON_DAEMON_TCP` (listener) are gone; the HTTP gateway (`vmon serve`) is the only remote protocol. `vmond` now serves the local Unix socket only.
- Removed the `VMON_SERVER` transport selector and the `mesh.json` client fallback in the CLI; a named context (`vmon context create/use`) is the only non-local transport, and mesh-admin commands resolve the selected context's gateway (local gateway when none is selected).
- Removed Rust/Python `allow_user_net`; macOS user-net snapshots now always serialize libslirp NAT state, snapshot format version is 3, and v1/v2 snapshots are rejected with recapture required.
- Split `python/vmon/server.py` into the `python/vmon/server/` package; `create_app` and `serve` remain re-exported from `vmon.server`, but direct file-path/module-layout assumptions must move to the package layout.
- Changed mesh durability defaults: replication auto-enables at a 60s cadence on mesh nodes unless `VMON_REPLICATE_SEC=0`, and automatic restore quorum auto-enables at `expected_members >= 3` unless `VMON_RESTORE_QUORUM=0`.
- Renamed Rust hypervisor binary/crate from `vmon` to `vmm`, mapping the user-facing self-identification and binary name in build and CI scripts, and resolved naming collision between the Rust binary and Python CLI.
- Renamed Python guest-agent host client from `vmon/agent.py` to `vmon/agent_client.py` and updated all importers (`sandbox.py`, `vmm.py`, test suite) to resolve "agent" naming collision.
- Removed the now-unneeded PATH collision-skip logic from the Python binary locator in `vmm.py`.
- Dropped all support for legacy snapshots older than the current snapshot format; previous snapshots must be recaptured.

### Added

- Added raw bidirectional `vmon exec --pipe` with guest workdir, environment, and timeout controls for machine protocols
- Added a per-sandbox `--allow-host-gateway` TAP rule for runner-owned host proxies without exposing arbitrary host ports
- Added `vmon gateway NAME --to TARGET` and the bidirectional `HostGateway` API for client-served sandbox host gateways
- Added support for publishing and lazy-consuming cloud disk exports (`gs://`, `s3://`) with range-addressable virtio-fs base mounts
- Added Go SDK support for persistent PTY sessions, VM resizing, and VPC management
- Added Freestyle compatibility facades for TypeScript, Python, and Go SDKs
- Added Google Cloud Platform (GCP) deployment stack with Pulumi and automated rollout scripts
- Added `--boot-concurrency` flag to bound concurrently booting local sandboxes
- Added `no_wait` option to sandbox creation to return once admitted instead of waiting for readiness
- Added `BatchCreate` RPC for creating multiple sandboxes over a single bidirectional stream
- Added `Watch` RPC to stream sandbox lifecycle transitions until ready or terminal
- Worker exposes `vmon_server_network_bytes_total` Prometheus metrics with ingress/egress direction labels on Linux
- Added a standalone fleet dashboard service (`vmon-dashboard`) that visualizes orchestration metrics — concurrent sandboxes, creation rate, CPU/memory allocation, network throughput, and live worker count — by aggregating Redis worker heartbeats and Prometheus worker metrics into live charts
- Added `vmon net-broker` systemd service to AWS worker deployment for privileged networking
- Added `iptables-nft` installation to AWS worker user data for network broker support
- Added container registry security policy (`/etc/containers/policy.json`) for image verification
- Added `vmon sched` horizontally-scalable scheduler process with in-memory worker table, Redis-fed placement, and direct-to-worker gRPC forwarding
- Enhanced `vmon bench` with memory-scaled open-loop burst mode, distinct offered/accepted/ready metrics, capacity-aware request planning, and closed-loop steady-state testing
- Added `--orch-redis`, `--orch-url`, `--orch-id`, `--orch-heartbeat-sec`, `--orch-dead-after-sec`, and `--orch-max-sandboxes` CLI flags for orchestration layer configuration
- Added `--vm-uuid` VMM flag to expose a stable SMBIOS system UUID (required by NVIDIA vGPU guests)
- Added `--vfio-gpu` VMM flag for NVIDIA SR-IOV vGPU assignment on x86_64 Linux
- Added embedded in-process Redis (`--embed-redis`) for single-host development without an external Redis daemon
- Added multi-tenant credential management with tenant-scoped token and key mapping
- Added per-sandbox history retention policies for disks and checkpoints
- Added system-wide audit logging for credential and key management operations
- Added network broker socket support for privileged networking operations
- Added template TTL configuration for automatic cleanup of unused images
- Added tenant-scoped credential management APIs (`list`, `put`, `delete`)
- Added restricted user-mode networking capability, allowing whitelists for specific host ports
- Added configuration options for history retention policies and template TTL settings
- Added tenant token and encryption key mapping configuration for multi-tenant deployments
- Added `vmon net-broker` CLI command for handling privileged network operations on Linux
- Added `sandbox.suspend()` for durable checkpointing while preserving identity
- Added `sandbox.history()` to list retained sandbox recovery points
- Added `sandbox.rollback()` for restoring to retained recovery points
- Added generation-tracked desired/observed sandbox lifecycle state, transactional durable suspend/resume, and non-destructive rollback cutover
- Added tiered `disk` and `checkpoint` recovery history with encrypted S3 publication, retention pins, and restart-safe garbage collection
- Added PostgreSQL-fenced owner leases, convergent migration handoff, and expiry-triggered VMM self-fencing in production clusters
- Added typed lifecycle, HA, and restart-policy fields to Python, TypeScript, and Go sandbox models
- Added host-brokered credentials support for sandbox creation
- Added `SnapshotAPI.delete()` for removing snapshots in TypeScript SDK
- Added production cluster mode with PostgreSQL ownership and lifecycle authority plus S3-backed portable recovery, replicas, and function artifacts
- Added idempotent single-node install and uninstall scripts plus a self-contained
- Added focused performance tests for create-to-first-exec latency and 32-clone
- Added real-guest compatibility workloads for headless Chromium and rootful
- Added Windows (WHP) support for sandbox snapshots, restores, and live-migration
- Added Windows support for virtual networking via TAP-Windows adapters
- Added Windows support for virtio-fs read-only volume mounts
- Added language switcher component to SDK documentation for easier navigation between SDKs
- Added Getting Started, Connect, Client, Sandboxes, Processes, Files and Ports, Volumes and Secrets, Snapshots, Durable Functions, and Errors reference guides to SDK documentation
- Added support for S3-backed guest mounts (`s3_mounts`) via SDK and CLI
- Added `--remote-fs` VMM attachment for proxy-backed read-only virtio-fs filesystems
- Added documentation for S3 mount lifecycle, credential management, and snapshot behavior
- Added sandbox-create admission validation for S3 bucket access
- Added `--jail` and Landlock security guidance for proxy-backed remote filesystems
- Added lazy S3 bucket mounts: `SandboxCreate.s3_mounts` exposes `s3://bucket/prefix` through a per-VM object proxy and read-only remote virtio-fs device, with volatile guest overlay writes, inline/env/anonymous credentials, and MinIO/R2-compatible endpoint overrides.
- Added support for configuring S3 bucket or prefix mounts via `s3_mounts` in Go, Python, and TS SDKs
- Added support for overlay filesystem mounts in sandbox environments
- Added support for S3-backed virtio-fs mounts to `vmon run` via `--s3-mount` and `s3_mounts` configuration
- Added S3 credential management (via env or inline) with secure masking in logs and API responses
- Added per-VM Unix-socket proxy for S3 object access to enable high-performance remote filesystem mounts
- Added `vmon run --remote-fs <tag>:<sock>` to mount read-only virtio-fs shares via host proxies
- Added comprehensive documentation for Vibemon platform, CLI, and SDKs (Go, Python, TypeScript)
- Added Python/TypeScript SDK support for durable function workers and stateful actors
- Added `RemoteFunction` and `BatchCall` primitives for remote function life-cycle management
- Added support for rich-type arguments, streaming generators, and lazy-map remote execution
- Added `@vmon.cls` decorators for stateful remote object definitions in Python
- Added `v1/apps/{namespace}/{app}/functions/{binding}/invoke` endpoint for app-bound invocations
- Added runtime protocol negotiation ensuring runner capabilities match function requirements
- Added I-JSON serialization safety checks, rejecting lone UTF-16 surrogates and non-string keys
- Added actor checkpoint state purpose validation to prevent public misuse of internal envelopes
- Added validation for function High Availability (HA) configurations, rejecting invalid setups
- Added application rollback support via `App.rollback` to revert to previous revisions
- Added `egress` network policy options to `App.function` for granular outbound traffic control
- Added `block_network` option to `App.function` to restrict sandbox network access
- Added `local()` invocation support for stateful actor methods to execute on the host
- Added `aclose()` methods to `Client`, `MeshDriver`, and `EndpointTransport` for cleanup
- Added deterministic function image resolution and validation for `Registry`, `Dockerfile`, `Python`, and `Template` sources
- Added build-time security validation for Dockerfiles, including forbidden directives and secret-masking
- Added pinned artifact mounting for functions, ensuring reproducible build environments
- Added automatic architecture-specific OCI resolution for function image builds
- Added cache-locking and deterministic digest verification for function image builds to prevent redundant work
- Added `vmond` image resolution logic, enabling secure server-side function image construction
- Added live-migration support with lazy RAM restoration and optimized memory delta transfers
- Added guest-write dirty page tracking to accelerate delta snapshot generation
- Added parallel block-level disk diffing to speed up migration synchronization
- Added `max_inputs_outstanding` flow control to `stream_inputs` for durable functions
- Added incremental artifact uploading with size and quota validation
- Added `ListResults` API for paginated retrieval of durable function execution results
- Added `AttemptFailureKind` categorization to distinguish between user and infrastructure errors
- Added `AttemptStats` for granular tracking of user-triggered versus infrastructure retries
- Added `CompletionResults` stream for batch calls to receive results in order of completion
- Added `App` handle and `AppFunction` to retrieve pinned functions from deployed applications
- Added I-JSON safety validation for JSON-encoded values, rejecting integers outside IEEE-754 range
- Added `ListResults` API for fetching paginated durable call results
- Added support for named and positional invocation arguments in durable calls
- Added `AttemptFailureKind` to categorize execution failures as user-level or infrastructure-level
- Added retention TTL support for artifacts via `PutArtifactHeader` and `ArtifactRecord`
- Added backpressure signaling for durable input streams with `max_inputs_outstanding`
- Added `max_inputs_outstanding` and input acknowledgments to the `StreamInputs` flow
- Added server-native durable function runtime with persistent workers and stateful actors
- Added durable function invocation metrics for scheduling, startup, and execution
- Added authenticated, portable JSON-only HTTP gateway for durable function invocation
- Added SQLite-backed store for durable function state and task management
- Added `vmon_function_*` metrics to the `vmon doctor` and stats endpoints
- Added `Function` and `App` primitives for remote function and application lookup in TS SDK
- Added portable `ValueEnvelope` serialization (JSON/CBOR) with artifact storage support for TS SDK
- Added durable server-native function calls with at-least-once execution and retry support
- Added structured lifetime management for groups of durable calls via `CallGroup`
- Added `App` and `Schedule` primitives for atomic grouping and automated task execution
- Added Zstandard (ZSTD) compression support to SDK `ValueEnvelope` serialization
- Added comprehensive `Function` and `BatchCall` primitives for durable remote function execution
- Added `LookupFunction` and `LookupFunctionRevision` for resolving deployed function revisions
- Added `Spawn`, `Remote`, `Map`, and `Results` APIs for managing function call lifecycles
- Added `FunctionCallFromID` to support reconstructing durable call handles across process boundaries
- Added `FunctionService` for remote function registration, management, and scheduling
- Added `ArtifactService` for immutable content-addressed function payload storage
- Added protocol-v2 guest runner for high-performance function execution
- Added durable scheduling and actor state management for persistent remote objects
- Added Python SDK support for durable remote function definitions and execution
- Added `@concurrent` and `@batched` decorators for configuring Python remote function policies
- Added Python SDK image building support (e.g., Python environment, apt/uv packages, environment)
- Added `ArtifactService` for managing content-addressed remote function artifacts
- Added `ArtifactService` for storage and retrieval of content-addressed byte sequences
- Added portable `ValueEnvelope` for checksummed serialization across language SDKs
- Added support for JSON and CBOR serialization formats in SDK communication
- Added gRPC support for all API operations, replacing the legacy HTTP/JSON transport
- Added gRPC-over-WebSocket bridge to enable full API access for browser-based clients
- Added Python SDK support for `@vmon.cls` stateful remote classes with lifecycle hooks
- Added streaming generators, lazy maps, and retries to Python SDK remote functions
- Added `vmon.is_remote()` to detect guest-side execution in Python SDK
- Added Python SDK support for automatic `stdlib.pickle` serialization of rich types
- Added Go SDK for client interaction with the Vibemon API
- Added unified DSN support for Go, Python, and TypeScript SDKs, covering HTTP(S), UDS, and mesh contexts
- Added lazy mesh discovery and automatic peer failover logic to SDK transport drivers
- Added unified resource namespaces (`sandboxes`, `volumes`, `snapshots`, `pools`, `mesh`) to all SDKs
- Added standardized remote function execution for Go, supporting warm pools and persistent workers
- Added `@vmon.cls` stateful remote objects with lifecycle hooks for state persistence across calls
- Added `Gather` and `Spawn` primitives for managing parallel remote execution sessions
- Added `connect` client factory, replacing the legacy `VmonClient` constructor
- Added native-Go `RemoteFunction` registration for high-performance function execution
- Added support for persistent in-guest session runners to improve remote execution performance
- Added `vmon` single binary consolidating CLI, server, and hypervisor
- Added Rust-native v1 HTTP API and WebSocket exec proxy
- Added TypeScript SDK with generated OpenAPI schema
- Added macOS user-mode networking (libslirp) support
- Added virtio-fs read-only host-share support
- Added virtio-rng entropy device feeding from host CSPRNG
- Added `vmon doctor` prerequisite diagnostics
- Added `vmon completion` for shell tab-completion
- Added `vmon build -f Dockerfile -t tag` to build OCI images locally
- Added per-sandbox `ha` tier selection (`off|async|rerun|async+rerun`)
- Added cluster-wide placement architecture selection via `--arch`
- Added `--save-token` to `vmon context create` for persistent credential storage
- Added `vmon doctor --serve` to validate daemon configuration
- Added `vmon_three_node_writable_volume_quorum_ha` e2e test covering quorum-gated crash restore of writable volumes
- Added per-sandbox durability tiers `ha=off|async|rerun|async+rerun`; mesh creates default to `async`, durable create records are replicated before acknowledgement, and `rerun` can re-execute an acknowledged record at a higher epoch when no checkpoint exists.
- Added quorum-granted, epoch-fenced, TTL self-fencing writable-volume leases for mesh contexts; writable volumes require at least three expected members, while read-only volumes remain unrestricted.
- Added HA and migration eligibility for networked sandboxes: Linux TAP and macOS user-net checkpoints carry network state, restore rebinds the destination networking, and mesh `fs_dir` creates are rejected in favor of volumes.
- Added request-scoped placement architecture selection for create/run/restore/fork, deriving unspecified arches from cached `skopeo inspect` image manifests intersected with live node arches and returning `arch_required`/`unplaceable` when placement cannot be derived.
- Added daemonless Dockerfile builds for local contexts through buildah or Docker buildx: `vmon build -f Dockerfile -t tag CTX` and `vmon run -f Dockerfile --context CTX`.
- Added the unified `ServeConfig` surface for `vmon serve --config`, `$VMON_CONFIG`, environment overrides, unknown-key rejection, and `vmon doctor --serve` validation.
- Added the cluster fault-injection harness and invariant tests covering record idempotency, fencing, and failover behavior.
- Added the nightly three-node `mesh-soak.yml` tc-netem soak workflow.
- Added `vmon context`, a client-side cluster target with gateway failover. `vmon context create <name> --server <url>` bootstraps a named context by fetching the gateway's mesh roster (`/v1/mesh/status`) and persisting its ordered peer-endpoint list; `--save-token` stores the bearer token in a private credentials file, while the default keeps reading tokens from `$VMON_API_TOKEN`. The CLI transport (`MeshTransport`) walks the roster in order and fails over only on connection-establishment failure; attached `run`/`exec`/`shell` and non-idempotent calls probe `/healthz` once and then run exactly once, while detached `run`/`restore` carry stable idempotency keys. A selected context that is missing or has no endpoints is a hard error, never a silent fall-through to the local daemon.
- Proved cluster crash-survival end-to-end on real hardware (gated two-node KVM e2e: boot a real microVM → replicate its checkpoint to a peer → kill the owner → the survivor restores the sandbox and the client fails over to it). Fixed two checkpoint bugs this surfaced that also broke `vmon mesh migrate` (previously only fake-tested): `MicroVM.restore` now persists the guest `mem`/`cpus` into VM metadata (a warm-restored sandbox otherwise failed replication/migration with "cannot determine the sandbox memory size"), and migration/replication checkpoints now carry the `agent-ready.json` template marker (with the volatile `content_digest` stripped) so the owning node can serve its own content-addressed checkpoint instead of returning 404. Also surfaced two Linux footguns the e2e tripped over: a deep `$VMON_HOME` exceeds the Unix-socket `SUN_LEN` limit, and `vmon` selects the host `/boot` kernel (which lacks built-in virtio) over a pinned microVM kernel.
- Extended crash-survival replication and `vmon mesh migrate` to stateful sandboxes with named volumes. Read-only volumes are divergence-free; writable mesh volumes now acquire quorum leases before boot/restore and are rejected on meshes with fewer than three expected members instead of relying on a host-local `flock`.
- Added per-sandbox runtime metrics in the Dashboard's **Metrics** tab
- Added a virtio-rng entropy device feeding the guest `/dev/hwrng` from the host CSPRNG (`/dev/urandom`), seeding the kernel CRNG early so first-boot `getrandom(2)` (TLS, key generation, language runtimes) does not block on a fresh microVM. Exposed as the `--rng` VMM flag on both the MMIO transport (all architectures) and the x86_64 virtio-PCI transport, and captured/reconstructed across snapshot/restore/fork. Agent sandboxes (`vmon run`, the SDK, and the web panel) boot with it by default — cached templates rebuild once on a bumped boot version, and the cross-node mesh stops advertising pre-rng templates. Verified by a gated HVF boot test reading guest entropy and an SDK end-to-end test that a sandbox exposes a working `/dev/hwrng`.
- Added `vmon ls <name>[:<path>]` to browse a microVM's guest filesystem
- Added client-side retry logic for idempotent sandbox creation and restoration
- Enabled idempotent sandbox creation and restoration across mesh-connected nodes
- Added live workload mobility across the mesh: `vmon mesh migrate <name> <node>` moves a running sandbox to another cluster node, and `vmon mesh leave --drain` evacuates a node's sandboxes before it leaves. Migration is offline and snapshot-based — the source is checkpointed (machine state + guest RAM), the target pulls the content-addressed checkpoint and restores an identical live sandbox (secrets carried over the cluster channel), ownership is remapped cluster-wide so every gateway transparently proxies to the new host, and the source is dropped only after the target confirms. Scoped to sandboxes without `fs_dir` host shares; networked Linux TAP/macOS user-net sandboxes and named volumes are now carried by the checkpoint/restore path.
- Added crash-survival HA for mesh sandboxes. Mesh-enabled nodes now get an automatic replication cadence from `ServeConfig` (60s by default, disabled with `VMON_REPLICATE_SEC=0`), rendezvous-ranked replica fan-out (`VMON_REPLICAS`), epoch-fenced ownership, anti-entropy create-record re-push, and orphan retry/requeue when a restore cannot safely complete.
- Added quorum-gated crash restore as the default for meshes with at least three expected members. Automatic restore collects a strict majority of the expected cluster through `GET /v1/mesh/reachable/{node}` before claiming an orphan; two-node meshes default quorum off and surface a warning in mesh status.
- Added a scoped `VMON_CLIENT_TOKEN` authorization tier that lets operators hand clients a token for normal sandbox routes while rejecting mesh-admin routes with `403`; the full `VMON_API_TOKEN` remains required for mesh control. Inter-node WebSocket proxying now supports `wss` when peers advertise `https` URLs.
- Added HA observability to `vmon mesh status` and `GET /v1/mesh/status`: per-node `stats` counters for replication, restore, and fencing; top-level `replicas_held`; status warnings; and per-sandbox durability tier plus checkpoint age/RPO.
- Added comma-separated `VMON_API_TOKEN` and `VMON_CLIENT_TOKEN` values so operators can run old and new tokens together during rotation; any listed value authorizes for that token's tier.
- Added gateway TLS configuration through `vmon serve --tls-cert` / `--tls-key` and `VMON_TLS_CERT` / `VMON_TLS_KEY`; peers advertising `https` continue to use `wss` for the inter-node exec proxy.
- Added the gated two-node cluster end-to-end runner (`just cluster-e2e` / `demo/cluster-e2e.sh`) and CI coverage on the self-hosted hypervisor runner for boot, failover, and restore.
- Added support for idempotent sandbox creation to prevent duplicate VM instantiation
- Added `vmon inspect <name>` to print detailed VM configuration as JSON
- Added `vmon stats <name>` to display live runtime VMM metrics
- Added `vmon extend <name> <secs>` to update a VM's runtime deadline
- Added `vmon inspect <name>`, `vmon stats <name>`, and `vmon extend <name> <secs>` CLI commands. `inspect` prints a VM's full detail view as highlighted JSON, `stats` renders the VMM's live runtime counters, and `extend` resets a running VM's wall-clock deadline (persisted so a rehydrated daemon reports the extended window). All three route through both the `vmond` daemon and the HTTP gateway; `stats` is backed by a new `GET /v1/sandboxes/{id}/metrics` route.
- Added `vmon ls <name>[:<path>]` to browse a microVM's guest filesystem from the CLI: it lists a directory as an `ls -l`-style table (mode, size, mtime, name; directories first, with `ls -F` suffixes) and falls back to a single `stat` row when the path is a file. The path defaults to `/`. The command routes through both the `vmond` daemon (new `fs_list`/`fs_stat` methods) and the HTTP gateway (`GET /v1/sandboxes/{id}/fs/list` and `/fs/stat`), reusing the engine filesystem API that already backs the web panel's file browser.
- Added `@function` decorator to execute local Python functions in a remote sandbox
- Added `RemoteFunction` class to manage serialized function execution and sandbox lifecycle
- Added `RemoteFunctionError` for handling failures occurring inside remote execution environments
- Added support for warm-restoring sandboxes with multiple virtio-fs volumes
- Included hypervisor backend and architecture in node state for mesh placement compatibility
- Added outbound internet access for microVMs by default on macOS/HVF
- Added outbound networking support via user-mode NAT for microVMs on macOS (HVF)
- Added automatic guest kernel provisioning for environments without a local kernel (e.g., macOS/HVF)
- Zero-setup `vmon shell`/`run` on hosts without a guest kernel (e.g., macOS/HVF): when neither `$VMON_KERNEL` nor a matching `/boot` kernel is present, the daemon downloads a pinned, checksum-verified kernel into `~/.vmon/assets` on first boot — no manual `just fetch-assets`. `find_binary()` now locates the locally built, HVF-signed `vmm` VMM through `cargo metadata` (native and cross `debug`/`release` layouts), so `$VMON_BIN` is no longer required, and `mkfs.ext4` is resolved from a keg-only Homebrew e2fsprogs install (`/opt/homebrew/opt/e2fsprogs/sbin`).
- Made `@vmon.function` remote functions usable beyond toy snippets: the shipped source now carries the module-level imports, helper functions/classes, and literal constants the function references (resolved with scope-aware `symtable` analysis, so parameters/locals never shadow a module symbol or pull an unused dependency into the guest), multi-line decorators are stripped via AST, and guest `print()` output is forwarded to the host. Added `RemoteFunction.map(iterable, concurrency=)`/`.starmap(..., concurrency=)` for parallel execution across an ephemeral, auto-torn-down sandbox pool (bounded concurrency, ordered results), and typed the `function` decorator with overloads so `.remote`/`.map`/`.starmap` are statically visible on the decorated symbol. Verified end-to-end in a real microVM (gated `tests/test_e2e.py::test_remote_function_runs_in_real_vm`).
- Completed the async `Sandbox.aio` surface to mirror the synchronous SDK: `snapshot`, `extend`, `metrics`, `tunnels`, and `create_connect_token`, plus an async `aio.filesystem` facade (`read_bytes`/`read_text`/`write_bytes`/`write_text`/`list_files`/`make_directory`/`remove`/`stat`), each dispatched off the event loop via `asyncio.to_thread`, with a parity guard test so future `Sandbox` methods do not silently skip `.aio`. Added a matching `RemoteFunction.aio` facade so remote functions are awaitable too (`await fn.aio.remote(...)`/`.map(...)`/`.starmap(...)`).
- Added `vmon doctor`, a first-run prerequisite check (VMM binary, macOS codesign entitlement, HVF/KVM, `skopeo`, `umoci`, `mkfs.ext4`, guest kernel, bundled agent, daemon, and host/Python environment) that prints remediation hints and exits non-zero on a hard failure, plus `vmon completion [bash|zsh|fish]` to emit a sourceable Click shell-completion script. The CLI's daemon-connection error path now points users at `vmon doctor`.

### Changed

- Open-loop benchmark admission throughput now uses the admission decision window instead of the full readiness drain
- AWS workers now preallocate a configurable network slot pool (`netSlots`, default 256)
- Dashboard now displays host network bandwidth (ingress/egress bytes per second) aggregated across workers when available
- Dashboard shows count of live backing worker VMs reporting heartbeats
- Increased VFIO high MMIO region size to support vGPU devices with larger memory requirements
- Updated AWS worker deployment to run as dedicated `vmon` user/group with proper permissions
- Updated AWS worker to require `vmon-netbroker.service` for privileged network operations
- Updated persistent volume removal to also purge corresponding encrypted volume archives
- Made sandbox IDs the public routing contract; Python, TypeScript, and Go SDKs
- Aligned Python and TypeScript sandbox lifecycle, exec, file, port, network,
- Lowered the Python SDK requirement to 3.11 and added CI coverage for Python
- Refilled warm-pool slots concurrently in bounded batches of 32 instead of
- Added sequenced lifecycle state to engine events and exposed stable
- Updated remote function error reporting to include full stack trace context in error objects
- Updated durable function runner to use bidirectional protocol handshake for capability discovery
- Refined checkpointing to include granular timing metrics for snapshot, stamp, and indexing steps
- Updated SQLite schema to version 5 for improved durable execution tracking
- Upgraded `invoke` endpoints to require strict JSON serialization for inputs and results
- Updated SDK health, info, and event response handling to enforce strict object validation
- Upgraded `Sandbox.network` and `Sandbox.set_network` in SDKs to use typed `SandboxNetworkPolicy`
- Changed SDK `Sandbox.tunnels` to return a `TunnelSet` object containing host/port targets
- Updated `App.function` decorators to accept and propagate network policy configurations
- Standardized local actor method invocation and lifecycle hook ordering
- Updated internal runner protocols to strictly validate I-JSON numeric types and object keys
- Refined `RemoteObject` initialization to explicitly distinguish between local and service actors
- Upgraded `StreamInputs` from client-streaming to bidirectional streaming
- Updated durable function HTTP gateway to require `application/json` content type
- Refactored `stream_inputs` to support bidirectional streaming and progress acknowledgments
- Switched durable function storage schema to version 3
- Updated durable function calls to support structured invocation arguments
- Enhanced durable function call results to support paginated output and streaming retrieval
- Updated `ResourceSpec` to define CPU requirements in absolute vCPUs (`cpus`) instead of `cpu_millis`
- Updated I-JSON serialization to enforce strict IEEE-754 range and object key constraints
- Migrated `StreamInputs` from unary to bidirectional streaming for improved result synchronization
- Removed client-side session ID management for call cancellations
- Updated `CallStats` to include granular `UserAttempt` and `InfraAttempt` counters
- Refactored `CallGraph` to use `ParentEdge` structures for call ancestry tracking
- Simplified `FunctionCall` API by removing deprecated client-side cancellation sessions
- Enhanced `Watch` event stream to automatically resume and recover across transport failures
- Improved `Map` implementation to include robust backpressure and input commitment tracking
- Updated durable call execution stats to distinguish between user-triggered and infra-level retries
- Changed `ResourceSpec` CPU quota definition from `cpu_millis` to total virtual CPUs (`cpus`)
- Refactored durable function snapshot records to include reloadable provenance and validation metadata
- Simplified `CallTarget` by consolidating actor and service receivers into a single `receiver` field
- Updated `CallInput` to support structured invocation arguments alongside scalar values
- Replaced the deprecated `BLAKE3` digest algorithm with `SHA256` for function snapshots
- Updated CLI to support durable function management commands and service-level interactions
- Refactored runner protocol handling to improve stream stability and error reporting
- Updated SDK function definition to support zero-deploy code or remote revision lookups
- Refactored SDK core to support asynchronous execution via `grpc.aio`
- Migrated all SDKs (Go, Python, TypeScript) to native gRPC communication
- Switched CLI to use gRPC for all daemon communication
- Updated Python and TypeScript SDKs to use a unified `Client` interface and DSN-based connectivity
- Refactored SDK object hierarchy to bind resources (sandboxes, volumes) to client sessions
- Standardized sandbox execution and process management across all language SDKs
- Streamlined SDK `exec` and `run` APIs to provide consistent `ExecExit` status reporting
- Migrated SDK clients to a unified `Client` interface across Go, Python, and TypeScript
- Streamlined remote function definitions to use persistent session runners instead of per-call execution
- Upgraded TypeScript and Go remote SDK transport logic to use session-aware dispatching
- Renamed project from `VibeVMM` to `Vibemon`
- Migrated CLI, daemon, and hypervisor backends to single `vmon` Rust binary
- Switched snapshot format from bincode to postcard
- Replaced Python-based FastAPI gateway with Rust-native axum server (`vmond`)
- Updated build system to use `cargo zigbuild` and `just`
- Updated local image building to use daemonless `skopeo` and `umoci`
- Defaulted mesh-enabled nodes to `ha=async` durability
- Switched CLI/SDK transport to use named contexts exclusively for remote connections
- Streamlined `vmon serve` configuration into a unified `ServeConfig` surface
- Replaced container engine dependencies (`docker`/`podman`) with daemonless OCI image tools (`skopeo` and `umoci`) for image pulling, inspection, and rootfs extraction
- Updated `vmon doctor` prerequisite checks to collect and verify `skopeo` and `umoci` availability instead of checking for a local container engine
- Flattened nested VMM counter groups into `group.field` rows in `vmon stats` and Dashboard
- Improved prewarm pool logic to distinguish between networked and block-network sandbox flavors
- Updated mesh request handling to distinguish between unreachable peers and ambiguous responses
- Changed HA replication to apply `VMON_REPLICATE_CONCURRENCY` backpressure (default `2`), skip unchanged-digest re-pushes from the owner, and dedupe peer-side when a receiver already holds the same sandbox id and digest.
- Improved error messaging for sandbox creation to indicate when retries with an idempotency key are required
- Refactored stdin forwarding loop in `vmon exec` to improve terminal responsiveness
- Enabled warm-restore and migration/HA paths for networked sandboxes, including Linux TAP reallocation and macOS user-net restore.
- Updated `vmon run` to enable networking by default on macOS, removing the requirement for `--block-network`
- Renamed the hypervisor binary from `vmon` to `vmm` to resolve naming collisions
- Renamed the project from VibeVMM to Vibemon, and the `VVM`/`vvm` brand prefix to `VMON`/`vmon` throughout. The binary, Python package, CLI, and daemon are now `vmon`/`vmond` (`python -m vmon`); environment variables are `VMON_*` (e.g. `VMON_HOME`, `VMON_API_TOKEN`, `VMON_E2E`); the state directory is `~/.vmon` with the daemon socket at `~/.vmon/vmond.sock`; guest kernel-cmdline keys, serial markers (`VMON_OK`), the bundled `vmon-agent`, the served web UI title, and the Rich console theme keys all follow suit. The generic term "virtual machine monitor" (`vmm`/`VMM`) is unchanged.
- Switched the snapshot on-disk format from bincode to postcard and advanced the current format to version 3, adding serialized libslirp state for macOS user-net snapshots and rejecting older snapshots with a recapture-required error.

### Fixed

- Fixed detached creates rejected during preparation failing to publish a terminal lifecycle event
- Fixed `BatchCreate` workers accepting missing payloads and schedulers hiding inbound stream failures
- Fixed potential interrupt stability issues during VFIO vGPU device initialization by disabling MSI/MSIX interrupts before configuration
- Fixed nested virtualization (KVM-on-cloud-VM) guest boot panics by clamping guest XCR0 and stripping unsupported xstate components (AVX-512/AMX) from CPUID leaves
- Fixed clippy lint warnings in vendored third-party crates by excluding `vendor/` from the lint surface
- Fixed race condition in S3 mount usage during sandbox initialization
- Improved naming stability and collision resistance for worker and template sandboxes
- Fixed local OCI reference validation to restrict path access to server image caches
- Added validation for `--remote-fs` tags and socket paths in CLI to prevent configuration errors
- Fixed worker-retire snapshot order to ensure persistence occurs before worker termination
- Fixed function placement logic to prioritize locality-based ranking when affinity is unset
- Fixed function registration to reject host/zone HA policies when cross-node execution is unavailable
- Fixed concurrent actor initialization to prevent redundant constructor execution
- Resolved durability race conditions in input stream handling and state recovery
- Corrected artifact validation logic to prevent truncation-based bypasses
- Fixed TTY stdin forwarding to ensure graceful EOF handling and prevent daemon crashes
- Fixed durability of call event stream, ensuring reliable reconnection and recovery from lag
- Fixed artifact download range and TTL metadata handling to ensure accuracy and consistency
- Improved TTY-based command execution reliability and stdin handling
- Fixed SDK JSON decoding to enforce strict object structures and reject malformed payloads
- Fixed SDK `Sandbox.metrics` and `Sandbox.tunnels` to return typed objects instead of generic maps
- Fixed `vmon+unix` DSN support removal in TS SDK, defaulting to `http://127.0.0.1:8000`
- Fixed `BatchCall` to prevent silent discard of terminal cancellation events
- Fixed durability of asynchronous task cancellation for remote function calls
- Fixed application schedule registration to correctly pin function revisions
- Fixed `MeshDriver` to correctly re-pin call owners when preferred endpoints change during execution
- Resolved JSON decoding issues by rejecting non-finite numbers and duplicate object keys
- Fixed race conditions in `vmon exec` stdin/stdout forwarding on TTY streams
- Corrected `CreateCallRequest` payload handling for structured function arguments
- Resolved race conditions in actor state recovery and checkpointing
- Fixed durability race conditions by enforcing stable call identifiers for persistence
- Fixed TTY-based exec session handling and stdin/stdout multiplexing consistency
- Fixed hanging `vmon exec` commands on TTY
- Fixed KVM vCPU run-loop transient `EAGAIN` error handling
- Improved `vmon stats` output by flattening VMM counter groups
- Fixed template resolution for virtio-fs volumes
- Resolved network default inconsistency on macOS
- Fixed hanging `vmon exec` commands and stdin forwarding on TTY
- Improved `vmon stats` output by flattening nested VMM counter groups
- Resolved `vmon run` network default inconsistency on macOS
- Fixed the remote page-source URL builder (`_remote_page_url`) to coerce the resolved host to `str`, fixing a type error and guarding the IPv6-bracketing check against non-string `getaddrinfo` results.
- Fixed the KVM vCPU loop to treat a `KVM_RUN` `EAGAIN` as a transient retry (re-enter the run loop) like `EINTR` rather than a fatal vCPU error, matching Cloud Hypervisor / Firecracker; `EAGAIN` occurs notably under nested virtualization (e.g. KVM-on-cloud-VM, Lima).
- Restored a green AArch64 Linux clippy CI gate: the FUSE_MKNOD/`FUSE_CREATE` mode checks now suppress `unnecessary_cast` for the `libc::S_IF*` constants (signed `c_int` on macOS, `c_uint` on Linux), `PagerFatal::new` is `const fn`, and the remote-pager test server takes its 4 KiB page by reference.
- Fixed template resolution to account for virtio-fs slot variations
- Prevented potential deadlocks in stdin forwarding when handling non-TTY streams
- Fixed mesh placement to strictly enforce hypervisor and architecture compatibility
- Fixed hanging `vmon exec` commands by correctly closing stdin when run from a TTY
- Fixed TTY stdin forwarding to prevent daemon crashes during shell execution
- Prevented premature stdin-EOF teardown during non-interactive shell commands
- Scoped the web panel's sandbox **Metrics** tab to the selected sandbox: it now polls `GET /v1/sandboxes/{id}/metrics` (the VMM's live per-sandbox runtime counters) instead of the process-global Prometheus `/metrics`, renders nested counter groups (`vm_exits`, `pager`, …) as grouped tables, and shows a neutral placeholder for non-running sandboxes rather than error-polling the running-only endpoint. Dropped the now-dead global-metrics client helper and its Vite dev-proxy entry.
- `vmon stats` now flattens nested VMM counter groups (`vm_exits`, `snapshot`, `pager`, `ksm`) into `group.field` rows instead of printing raw Python dict reprs.
- Corrected the `prewarm` contract and its docstring: a networked Linux sandbox needs a per-sandbox host TAP a pre-forked pool cannot bake in, so `prewarm` warms the block-network flavor (claimed by `Sandbox.create(image=ref, block_network=True)` — the shape the web panel's create form and `vmon shell` use) while a default networked Linux create warm-restores directly; macOS warms the user-NAT flavor a default create claims. Added regression tests pinning the prewarm→claim path on each host.
- `find_binary()` now resolves the most recently built `vmm` across the cargo `release`/`debug` layouts, so a fresh `just build` (debug) is no longer shadowed by a stale `release` artifact from an earlier `just release` (which surfaced as `unexpected argument '--rng'` against an outdated binary). `$VMON_BIN` still wins and `PATH` remains the final fallback.

## 0.2.0

### Added

- A Modal-style `vmon` CLI: colorized, grouped help (rounded command panels, green accent) rendered with `click` + `rich`, plus a new `vmon shell` command that drops into an ephemeral interactive Linux shell — attaching to a running VM instantly, warm-booting a snapshot, or cold-booting a fresh image (default `debian:stable-slim`, override with `$VMON_SHELL_IMAGE`) and removing it on exit. The shell allocates a PTY automatically when attached to a terminal (`--pty`/`--no-pty`), forwards `SIGWINCH` resizes and raw stdin, and `-c '<cmd>'` runs a one-off command; `vmon exec -t` reuses the same interactive PTY path. Ephemeral VMs are torn down server-side even on client disconnect or boot failure. The CLI keeps its stdlib daemon client and emits plain, pipe-parseable output when not attached to a terminal.
- Docker-like client/daemon split for the `vmon` CLI: a thin stdlib client (`vmon.client`) talks to a zero-config, auto-started local daemon (`vmon.daemon`, `python -m vmon.daemon`) over a Unix socket at `~/.vmon/vmond.sock`, mirroring the VMM's newline-delimited JSON protocol. The daemon is the single owner of `~/.vmon`: it wraps a new dependency-free engine (`vmon.core.Engine`) that holds the VM registry, rehydrates running VMs from disk on restart (re-acquiring volume locks), and spawns one VMM process per microVM. The CLI no longer imports the VM SDK, spawns the VMM, or touches `~/.vmon` directly; `vmon run`/`ps`/`logs`/`exec`/`stop` and the new `vmon daemon start|stop|status` all route through the daemon. The FastAPI `Supervisor` became a thin adapter over the same engine, and `vmon serve` now runs the daemon **and** the HTTP/web gateway over one engine (single owner per `~/.vmon`). The engine/daemon/client stay stdlib-only (only the CLI's presentation layer adds `click`/`rich`); `fastapi`/`uvicorn` stay in the optional `[server]` extra. Set `VMON_REMOTE=host:port` (with `VMON_API_TOKEN`) to drive a remote daemon started with `VMON_DAEMON_TCP=host:port`.
- Apple Silicon macOS HVF host support was added for `aarch64` Linux guests: direct-kernel `Image` boot, serial console, in-kernel GICv3, PSCI vCPU bring-up, virtual timer, virtio-mmio block/fs/console, and HVF snapshot capture plus cold restore and copy-on-write fork into fresh vCPUs, selected at compile time when KVM is absent. The binary is ad-hoc codesigned with the `com.apple.security.hypervisor` entitlement. TAP networking (`--tap`) is not supported on macOS/HVF.
- A capability-driven end-to-end integration suite under `tests/` that runs the same tests across Linux/KVM (`x86_64` and `aarch64`), macOS/HVF, and Lima/KVM-on-macOS, opted into with `VMON_E2E=1`. Per-architecture guest assets (x86_64 `vmlinux`, aarch64 `Image`) are fetched by `demo/fetch-test-assets.sh`, and macOS runs route each test binary through `demo/hvf-test-runner.sh` to ad-hoc codesign the spawned VMM. Adds user-mode-NAT networking tests (DHCP + outbound NAT) and a hypervisor-free CLI capability matrix (`tests/cli_matrix.rs`).
- VMM wall-clock deadlines via `--timeout-secs`, `status.json` lifecycle output, and deadline extension through the control API.
- Writable virtio-fs named volumes with repeatable `--volume tag:dir[:ro]`, plus SDK `Volume(name)` support with a single-writer lock.
- Guest-agent pty exec with resize, TCP readiness probes, virtio-fs mounting, and network configuration hooks.
- Sandbox secrets through `Secret.from_dict` and `Secret.from_env`; secret values are injected into exec environments and omitted from VM metadata.
- Sandbox egress controls for blocked networking, CIDR allowlists, DNS-pinned domain allowlists, inbound CIDR restrictions, public tunnels, and connect-token authenticated port proxying.
- Snapshot-to-image flow through `Sandbox.snapshot_filesystem(...)`, with a 30-day default TTL and `Sandbox.create(template=...)` restore.
- Warm pools for template-backed sandboxes using pre-forked copy-on-write clones with cold-restore fallback.
- Sandbox tags, `Sandbox.from_id`, async `Sandbox.aio.*` wrappers, REST filtering by tag, SSE lifecycle events, metrics, OpenAPI docs, and pty exec over WebSocket.
- Transparent guest-RAM zram/paging via `--mem-target-mib`, with compressed in-process storage, swap overflow, userfaultfd fault-in, and pager metrics.
- Host KSM hints via `--ksm` so co-resident forked clones can re-merge identical private pages when the operator enables KSM.

- Linux `x86_64` and `aarch64` KVM host support is documented, including kernel image expectations and virtio transport support.
- x86_64 virtio PCI transport with MSI-X support for supported devices; MMIO remains the portable default.
- Snapshot restore and copy-on-write fork paths for MMIO-backed block, net, console, and serial state.
- x86_64 virtio PCI transport snapshot, restore, and copy-on-write fork, complementing the MMIO snapshot path.
- Writable and read-only virtio-fs device state (shared tag, mount metadata, inode table, and mode) captured in snapshots and reconstructed on restore.
- Snapshots use on-disk format version 1, recording the hypervisor-backend tag and distinct virtio-net backend variants so a snapshot is only restored on the backend that captured it (KVM on KVM, macOS/HVF on macOS/HVF); cross-backend or unsupported-version restores are rejected with a clear error.
- Virtio-fs device support for exposing host directories to the guest, including writable named volumes.
- Virtio-console guest-agent channel and post-restore command dispatch.
- `metrics` JSON lifecycle method exposing additive runtime counters over the v1 control API.
- UEFI boot via operator-supplied firmware: x86_64 OVMF/EDK2 ROM mapping and aarch64 `QEMU_EFI.fd` firmware boot through `--boot-mode uefi --firmware <fd>`.
- Linux process sandbox: seccomp syscall filtering, Landlock path policy, `no_new_privs`, resource-limit tightening, and an optional root UID/GID drop.
- Minimal CI, release notes, and vulnerability-reporting policy.

### Changed

- Stage-B process filters (seccomp syscall filtering, Landlock path policy, `no_new_privs`, and resource-limit tightening) are now enabled by default. Use `--no-sandbox` to opt out for local development (rejected together with `--jail`); `--sandbox` is still accepted but redundant, and `--jail` always forces the filters on. `--sandbox-uid`/`--sandbox-gid` remain required only under `--jail`, while standalone default-on filters drop privileges only when started as root with both provided.
- Named volumes are excluded from snapshots and re-attached by name/path on restore or fork, matching persistent volume semantics.

### Fixed

- The default seccomp allowlist now permits `setsockopt` and `renameat`, which the control/agent servers (accepted-socket read/write timeouts) and snapshot publish (`fs::rename`) require. Previously the sandbox silently dropped every control client before the banner and failed snapshot writes on `aarch64`.
- The pinned `aarch64` integration kernel is now the firecracker-ci `vmlinux-6.1.128` Image; the previous quickstart kernel did not drive vmon's `ns16550a` UART and hung at boot under both KVM and HVF.
- macOS/HVF pause kicks now use per-vCPU `hv_vcpu_run` entry tracking instead of broadcasting to every registered vCPU, avoiding routine kicks to parked or host-side vCPUs during pause/resume and delta snapshots.

### Hardened

- Snapshot files are written as generations and published through a manifest after state and memory data are fsynced.
- Snapshot restore validates version, architecture, memory layout, serial FIFO size, device addressing, backend/device consistency, queue counts, and ready virtqueue RAM ranges.
- Snapshot restore fails closed on genuinely unsupported inputs, including architecture mismatches and snapshot versions newer than the supported format.
- Pause/snapshot coordination now bounds vCPU and worker waits and propagates worker drain failures instead of snapshotting partially drained device state.
- virtio-blk drains in-flight `io_uring` requests before snapshot and reports short or failed completions as I/O errors.
- Demo scripts now mark failed in-guest checks and exit nonzero instead of treating guest failures as successful host runs.
- Control socket binding requires a private parent directory, refuses unsafe stale paths, uses mode `0600`, bounds command lines/timeouts, and checks same-UID peers on Linux.
- CLI validation rejects unsupported host/transport combinations and caps accidental launch fanout, CPU count, and memory size.

### Known limitations

- Production isolation is not claimed; the VMM has not had a security audit.
- CI does not boot guests and does not require `/dev/kvm`.
- Snapshot restore requires a matching build architecture, the same hypervisor backend that captured the snapshot, and the current on-disk format version (1); snapshots from older or newer versions are rejected with a clear error (recapture required).