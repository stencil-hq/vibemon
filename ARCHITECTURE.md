# Vibemon architecture

Normative design for the E2B-compatible vibemon platform. When code and this
document disagree, one of them is a bug. E2B wire-level facts referenced here
live in `spec/e2b/` (vendored upstream specs) and `docs/src/reference/e2b-compat.md`
(endpoint-by-endpoint compatibility matrix).

## 1. Shape

One binary, `vmon`, three entry points:

| Command | Purpose |
|---|---|
| `vmon vmm …` | Per-VM monitor (the `vmm` crate). Spawned by the node role; never by users. |
| `vmon serve --role node,driver …` | Long-running server. A process runs the **node** role (hosts microVMs), the **driver** role (E2B API, scheduling, ingress), or both. |
| `vmon admin …` | Operator tooling (teams, users, API keys, limits, system teams) against the store of a running driver, through its cluster listener (`--cluster-url`); `delete-team` runs on that driver (`DELETE /driver/v1/teams/{team}`). The admin token is `vmon serve --admin-token`. |

```mermaid
graph TD
  SDK[E2B SDKs / CLI] -->|HTTPS api.domain, port-id.domain| D1[driver]
  SDK --> D2[driver]
  D1 <-->|gossip UDP/TCP| D2
  D1 <-->|gossip| N1[node]
  D2 <-->|gossip| N2[node]
  D1 <-->|raft over cluster HTTP| D2
  D1 -->|cluster HTTP: node API, tunnels| N1 & N2
  N1 -->|spawn| V1[vmon vmm] --> G1[guest: systemd/OpenRC + vmon-agent as envd]
```

- **Gossip memberlist** (`cluster::gossip`): every process. Membership,
  liveness, and per-member metadata (roles, addresses, capacity). This is how
  nodes and drivers find each other.
- **Raft KV** (`cluster::kv`): drivers are raft voters; node-only processes are
  KV clients that forward to a driver. Holds hot, cluster-coordinated state
  (live sandbox catalog, admission counters, locks, artifact locations, §6)
  and, under `db/…`, the driver's durable system of record (`driver::store`,
  §7: teams, keys, templates, builds, sandboxes, volumes, secrets, events,
  webhooks). There is no external database.
- **Node** (`node` crate): runs VMs, builds templates, stores artifacts and
  volumes, exposes the node API and guest tunnels on the cluster listener.
- **Driver** (`driver` crate): E2B REST API, auth, placement, lifecycle
  supervision, build supervision, ingress proxy for sandbox traffic.
- **Guest agent** (`agent` crate, `vmon-agent`): installed as `/usr/bin/envd`
  and run as the `envd` service under the template's systemd/OpenRC (PID 1
  only in build VMs and in templates of unknown distributions, §10). Serves
  the GC4 control channel on the `vmon.gc4` virtio-console port and an E2B
  **envd**-compatible HTTP/Connect server on guest TCP `49983`.

Monolithic = one `vmon serve --role node,driver`. Distributed = any mix; all
processes discover each other through gossip seeds (`--join`).

## 2. Workspace

| Path | Crate | Owns |
|---|---|---|
| `vmm/` | `vmm` | Core VMM (KVM/HVF/WHP). Unchanged except targeted fixes. |
| `agent/` | `vmon-agent` | Guest init + GC4 control + envd. Also exports `proto` (GC4 codec) for host use. |
| `cloud/` | `vmon-cloud` | Object auth helpers used by `vmm` remote rootfs. |
| `cluster/` | `vmon-cluster` | `gossip`, `kv` (openraft), `meta` (typed member metadata), `Cluster` facade, cluster HTTP auth helpers. |
| `node/` | `vmon-node` | VM runtime, GC4 host client, tunnels, networking, egress proxy, images/builds, artifacts, volumes, metrics/logs, node API server (`node::api`) and client (`node::client`). |
| `driver/` | `vmon-driver` | E2B API (`driver::api`), KV-backed store (`driver::store`), auth, scheduler, lifecycle, builds, ingress proxy, admin commands. Depends on `vmon-node` for `node::api` DTOs and `node::client`. |
| `src/` | `vmon` (bin) | Argument parsing, config, role wiring, `vmon admin`. |
| `e2e/` | — | Real-SDK end-to-end suites (Python `e2b`, JS `e2b`) driven against a live `vmon serve`. |
| `templates/` | — | Template definitions we ship (`base`, `code-interpreter-v1`, `desktop`, `mcp-gateway`, the vmon CI runner image `ci`, the running single-node cluster `k3s`, and the `ubuntu-systemd` reference template) as E2B v2 build scripts. |
| `kernel/` | — | vmon guest kernel: cloud-hypervisor `ch_defconfig` + fragments (netfilter/nft, IPv6, bridge, cgroup v2, BPF/BTF, NFS, …) and the reproducible `build.sh` behind `just kernel` and the release `kernel` job. |
| `spec/e2b/` | — | Vendored upstream specs (OpenAPI, envd protos). |

Runtime: tokio (multi-thread) in `serve`; axum 0.8 / hyper 1 for HTTP;
reqwest (rustls) for outbound HTTP; openraft 0.10 (`=0.10.0-alpha.37`).
The `vmm` crate stays synchronous.

## 3. Listeners and addressing

| Flag | Default | Protocol | Served by |
|---|---|---|---|
| `--listen` | `0.0.0.0:3000` | public HTTP/1.1 + h2c | driver: E2B API + sandbox ingress |
| `--tls-listen` + `--tls-cert/--tls-key` | off | public HTTPS (h2/http1.1 ALPN) | same router as `--listen` |
| `--cluster-listen` | `0.0.0.0:7947` | internal HTTP | `/cluster/v1/*` (raft, kv), `/node/v1/*` (node API, tunnels), `/driver/v1/*` (driver operations for `vmon admin`) |
| `--gossip-listen` | `0.0.0.0:7946` | UDP (probes) + TCP (push-pull) | gossip |
| `--kv-resp-listen` | off | Redis protocol (RESP2) | cluster KV for `redis-cli`/`redis-benchmark` (§5.3) |

`--advertise <ip>[,<ip>…]` (`VMON_ADVERTISE`) lists the IPs peers reach a
process at, gossip and cluster listener alike, in preference order. Unset:
the IP `--cluster-listen`/`--gossip-listen` bind when it is specific (the two
must agree, else startup fails), or, when both bind a wildcard, every eligible
interface IP (`addrs::advertisable`). Peers dial the gossip port on the
member's current route (§5.2) and the cluster listener at
`http://<that ip>:<cluster_port>` (`MemberMeta::cluster_url`); the default
plain-HTTP `--public-url` uses the first advertised IP.

Cluster HTTP and gossip are authenticated with the shared `--cluster-secret`
(`VMON_CLUSTER_SECRET`): HTTP uses `Authorization: Bearer <secret>`
(constant-time compare); gossip packets carry an HMAC-SHA256 tag keyed by
`HKDF(secret, "vmon-gossip")`. Unauthenticated packets are dropped.

Every TCP socket these listeners accept or the process dials (node client,
reqwest clients, gossip push-pull, envd, egress) sets `TCP_NODELAY`: responses
are written in several segments, and Nagle + delayed ACK would add ~40 ms to
each request.

Public request dispatch (driver), in order:
1. Host `<port>-<sandboxID>.<domain>` (left-most label split on the first `-`) → ingress.
2. Headers `E2b-Sandbox-Id` + `E2b-Sandbox-Port` present → ingress.
3. Otherwise → E2B API router (also serves `/health`, CLI login pages, `/volumecontent/…`, and the admin dashboard at `/dashboard/`).

`--domain` (`VMON_DOMAIN`) is the sandbox domain; the API is expected at
`api.<domain>` but the router never requires that Host.

## 4. Identifiers and secrets

| Thing | Format |
|---|---|
| `NodeId` | random `u64`, persisted in `<data>/node-id`, rendered as 16 lowercase hex. Also the openraft node id. |
| sandbox ID | `i` + 20 × `[a-z0-9]` (never contains `-`). |
| template ID | 20 × `[a-z0-9]`. |
| build ID, team ID, user ID, volume ID | UUID v4. |
| API key | `e2b_` + 40 lowercase hex; stored as SHA-256 + AES-256-GCM ciphertext (to return it in `GET /teams`). |
| envd access token | `hex(HMAC-SHA256(seed, sandboxID))`, seed = `HKDF(cluster-secret, "envd-token")`. |
| traffic access token | `hex(HMAC-SHA256(seed, "sandbox-traffic-" + sandboxID))`. |
| JWTs (CLI access tokens, volume tokens) | HS256 keyed by `HKDF(cluster-secret, "jwt")`. |
| AES-GCM data key (API keys, env vars, secret values, webhook secrets) | `HKDF(cluster-secret, "data-key")`; ciphertext = 12-byte nonce ‖ AES-256-GCM output. |
| template file upload URL signature | `hex(HMAC-SHA256(HKDF(cluster-secret, "upload-url"), path + "\n" + expires))`, query `expires=<unix>&signature=<hex>`. |
| CLI refresh token | 64 hex; stored as SHA-256; rotated on every refresh (reuse of a rotated token revokes all of the user's refresh tokens). |
| webhook signature (`e2b-signature`) | unpadded `base64(SHA-256(signatureSecret + body))` (upstream algorithm). |

Rotating `--cluster-secret` invalidates stored ciphertexts; this is
documented operator behavior.

## 5. Cluster crate (`vmon-cluster`)

### 5.1 Member metadata (`cluster::meta`)

```rust
pub struct NodeId(pub u64);                 // Display = 16 hex; serde as string
bitflags-like: pub struct Roles { pub node: bool, pub driver: bool }
pub struct MemberMeta {
    pub roles: Roles,
    pub hostname: String,                   // machine host name (display)
    pub cluster_port: u16,                  // internal HTTP port on every advertised IP
    pub public_url: Option<String>,         // drivers: public base URL
    pub version: String,                    // vmon version
    pub started_at_ms: u64,
    pub node: Option<NodeCapacity>,         // present iff roles.node
    pub raft: Option<RaftStatus>,           // present iff roles.driver
}
pub struct NodeCapacity {
    pub arch: String,                       // "x86_64" | "aarch64"
    pub backend: String,                    // "kvm" | "hvf" | "whp"
    pub os: String,                         // "linux" | "macos" | "windows"
    pub cpu_model: String,                  // host CPU model name (display only)
    pub cpu_baseline: String,               // snapshot-compatibility key (`vmon vmm --print-cpu-baseline`), never displayed
    pub cpus: u32, pub memory_mb: u64, pub disk_free_mb: u64,
    pub vcpus_used: u32, pub memory_used_mb: u64, pub sandboxes: u32,
    pub builds: u32,
    pub draining: bool,                     // admin "draining"/"unhealthy" status
    pub features: Vec<String>,              // e.g. "egress-domains", "egress-proxy", "net-tap", "net-user"
    pub cached_builds: Vec<String>,         // build IDs with local artifacts (bounded, most recent first)
    pub macos_slots: u32,                   // macOS guests the node may run at once (0 = Linux guests only)
    pub macos_used: u32,                    // macOS guests running or being started
}
pub struct RaftStatus { pub cluster_id: Option<String>, pub leader: Option<NodeId>, pub voter: bool, pub term: u64 }
impl MemberMeta { pub fn cluster_url(&self, member: &Member) -> String }  // http://{member.addr.ip()}:{cluster_port}
```

Encoded as JSON bytes inside gossip (≤ 4 KiB; `cached_builds` is truncated to fit).
No member publishes its internal HTTP URL: each process derives it from
`cluster_port` and its own route to the member (§5.2), so HTTP to a peer
(raft RPCs, KV forwards, node API) takes the same LAN-first path as its gossip
probes. `hostname` and `cpu_model` are for display only.

### 5.2 Gossip (`cluster::gossip`)

SWIM-style, implemented in-house (no external memberlist crate):

- Wire format `VG2` (magic + version prefix of every body). A member update
  carries every advertised address, so `VG1` (one address per member) and
  `VG2` processes drop each other's packets: upgrade every member together;
  there is no rolling upgrade from `VG1`.
- UDP: `Ping{seq, target}`, `Ack{seq}`, `PingReq{seq, target, addr}`,
  `IndirectAck{seq}`, plus `Gossip` (updates only, sent every 200 ms to 3
  random live peers while updates are pending); every packet (≤ 1400 B)
  piggybacks the least-transmitted member updates (`Alive|Suspect|Dead|Left`
  with incarnation, 1–16 advertised addresses, plus `Meta{version, bytes}`),
  each retransmitted `4 × ⌈log10(n+1)⌉` times. Metadata > 997 B (what fits a
  packet next to an update with 16 IPv6 addresses) is announced by version
  only; receivers fetch it with a push-pull to its owner.
- Addresses: a member advertises every IP it is reachable at (≤ 16):
  `GossipConfig::advertise` (`--advertise`); else the bind IP when specific;
  else every `addrs::advertisable` interface IP of the bind family (no
  loopback, link-local, or container/VM bridges; default-route IP first). The
  interfaces are re-read every 30 s; an automatic list that changed is
  re-advertised with an incarnation bump (`Gossip::set_addrs`). Each process
  orders a peer's addresses by `addrs::rank` against its own interfaces
  (re-read on the same period): 0 own IP or attached subnet (LAN), 1 other
  private, 2 overlay (CGNAT `100.64.0.0/10`, Tailscale `fd7a:115c:a1e0::/48`),
  3 public; equal ranks keep the advertiser's order. `Member::addrs` holds
  this order; relayed updates keep the advertiser's.
- Routes: `Member::addr` is the address this process currently reaches the
  member at (UDP, push-pull, and `MemberMeta::cluster_url`); routes are local
  choices and never gossiped, and every change publishes
  `MemberEvent::Updated`. A member that is new, comes back from
  `Dead`/`Left`, or advertises a new list (newer `Alive` incarnation) starts
  at its best-ranked address, or keeps its route while still advertised. All
  its addresses are pinged at once and the best-ranked one answering within
  the ack timeout becomes the route; until then consumers see the unverified
  best-ranked address (`Joined` carries it, the switch is an `Updated`).
- Probe every `probe_interval` (1 s) to a round-robin shuffled member: ping its
  route (the only ping that piggybacks updates) and every better-ranked
  address, then wait up to the ack timeout (500 ms) for the best-ranked one.
  Without a direct ack, ping its remaining addresses and send `PingReq` for
  the route to `k=3` helpers (a helper pings the requested address and, when
  its own route to the target differs, that one too), then wait the rest of
  the probe interval. A direct ack moves the route to the best-ranked address
  that answered: failover when the route stops answering, and back once a
  better-ranked address answers again. An indirect ack only confirms
  liveness. Nothing answered → `Suspect`: a member is suspected only when none
  of its addresses answered the prober and no helper reached it. Suspicion timeout
  `5 × max(1, ⌈log10(n+1)⌉) × probe_interval` → `Dead`. Refutation by
  incarnation bump, also against an `Alive` claim at the current incarnation
  listing other addresses (incarnation and `meta_version` start at the
  wall-clock ms, so a restarted member outranks its previous life).
  `Dead`/`Left` members are reaped from the table after 1 h.
- TCP push-pull: full-state exchange on join and every 30 s with a random
  alive member through its route (anti-entropy) plus a random dead member
  (reconnect), dialing its addresses in rank order until one answers as that
  member, which becomes its route. Metadata fetches dial the route first, then
  the other addresses in rank order. A `Dead` received via push-pull is merged
  as `Suspect`, so the member refutes — this is what heals partitions.
- Metadata: `set_meta` bumps a per-member `meta_version`; newer version wins.
  Metadata updates are rate-limited (≥ 1 s apart) by the caller.

```rust
pub struct GossipConfig { pub id: NodeId, pub bind: SocketAddr, pub advertise: Vec<SocketAddr>,
                          pub secret: Vec<u8>, pub probe_interval: Duration,
                          /* timeouts…, */ pub refresh_interval: Duration }
pub struct Gossip;  // Clone (Arc inside)
impl Gossip {
    pub async fn start(cfg: GossipConfig, meta: Vec<u8>) -> io::Result<Gossip>;
    pub async fn join(&self, seeds: &[String]) -> io::Result<usize>; // host:port; DNS resolved; returns contacted
                                                                      // (self skipped; Err if foreign seeds given and none reached)
    pub fn local_addr(&self) -> SocketAddr;                           // first advertised addr (port 0 → bound port)
    pub fn set_addrs(&self, addrs: Vec<SocketAddr>) -> io::Result<()>; // re-advertise (incarnation bump; no-op if unchanged)
    pub fn dropped_packets(&self) -> u64;                             // unauthenticated/malformed packets+frames
    pub fn members(&self) -> Vec<Member>;                             // includes self
    pub fn member(&self, id: NodeId) -> Option<Member>;
    pub fn set_meta(&self, meta: Vec<u8>);
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<MemberEvent>;
    pub async fn leave(&self, timeout: Duration);
}
pub struct Member { pub id: NodeId,
                    pub addr: SocketAddr,        // route: how this process reaches the member
                    pub addrs: Vec<SocketAddr>,  // every advertised address, best-ranked first
                    pub state: MemberState, pub incarnation: u64, pub meta_version: u64, pub meta: Vec<u8> }
pub enum MemberState { Alive, Suspect, Dead, Left }
pub enum MemberEvent { Joined(Member), Updated(Member), Failed(Member), Left(Member) }
// GossipConfig::new(id, bind, advertise, secret) fills production timings; all timings are pub fields.
// Joined: new member or Dead/Left → Alive. Updated: meta/addresses/route change, Alive↔Suspect,
// own set_meta/set_addrs.
// Dropping the last Gossip handle stops its tasks without announcing Left.
```

### 5.3 Raft KV (`cluster::kv`)

openraft 0.10 (`=0.10.0-alpha.37`, default `leader_adv` leader ids, network
v2). Voters: driver processes. Persistent log, vote, and snapshots under
`<data>/raft/` (fsync'd). State machine: ordered map `String → Entry` plus
TTL index. openraft batches concurrent `client_write`s into one log append
(one `fdatasync` for all entries handed to `RaftLogStorage::append`): every
write that reaches the raft core during an append joins the next one (group
commit).

```rust
pub struct Entry { pub key: String, pub value: Vec<u8>, pub create_rev: u64, pub mod_rev: u64,
                   pub expires_at_ms: Option<u64> }
pub enum Compare { Exists(String), Missing(String), ModRev { key: String, rev: u64 },
                   Value { key: String, value: Vec<u8> }, CountBelow { prefix: String, limit: u64 } }
pub enum Op { Put { key: String, value: Vec<u8>, ttl_ms: Option<u64> }, Delete { key: String },
              DeletePrefix { prefix: String },
              PutStamped { prefix: String, suffix: String, value: Vec<u8>, ttl_ms: Option<u64> },
              Append { streams: Vec<String>, value: Vec<u8> } }
pub struct Txn { pub compare: Vec<Compare>, pub success: Vec<Op>, pub failure: Vec<Op> }
pub struct TxnResult { pub succeeded: bool, pub revision: u64 }
pub struct Range { pub prefix: String, pub after: Option<String>, pub limit: Option<usize>, pub reverse: bool }

pub struct Kv; // Clone
impl Kv {
    pub fn connect(drivers: Vec<String>, secret: &[u8]) -> anyhow::Result<Kv>;      // remote handle over fixed driver URLs (`vmon admin`)
    pub async fn get(&self, key: &str) -> Result<Option<Entry>, KvError>;            // follower-local read (may lag ≤ heartbeat)
    pub async fn get_consistent(&self, key: &str) -> Result<Option<Entry>, KvError>; // leader read-index
    pub async fn list(&self, prefix: &str) -> Result<Vec<Entry>, KvError>;           // follower-local
    pub async fn range(&self, range: &Range) -> Result<Vec<Entry>, KvError>;         // follower-local, ordered page
    pub async fn sync(&self) -> Result<(), KvError>;                                 // read barrier for the local reads above
    pub async fn txns(&self, txns: Vec<Txn>) -> Result<Vec<TxnResult>, KvError>;     // one entry, in order, all or none; forwarded to leader
    pub async fn txn(&self, txn: Txn) -> Result<TxnResult, KvError>;                 // txns(vec![txn])
    pub async fn put(&self, key: &str, value: Vec<u8>, ttl: Option<Duration>) -> Result<u64, KvError>;
    pub async fn delete(&self, key: &str) -> Result<bool, KvError>;
    pub fn watch(&self, prefix: &str) -> tokio::sync::mpsc::Receiver<WatchEvent>;   // drivers only: applied-state events
}
pub enum KvError { NoLeader, Unavailable(String), Rejected(String), Io(String) }
```

- Time: the leader stamps `now_ms` into every proposed command; TTL expiry is
  evaluated against the applied command time (deterministic). The leader
  proposes `Expire{now_ms}` once per second; reads hide entries already past
  their expiry relative to the last applied time.
- Node-only processes: `Kv` is a client that sends every call to a live driver
  (`POST /cluster/v1/kv/{op}`), retrying the next driver on connection failure.
  `Kv::connect` builds the same client over fixed driver URLs for processes
  outside the cluster (`vmon admin`).
- Drivers serve `/cluster/v1/raft/{append,vote,snapshot}` (JSON
  `AppendEntriesRequest`/`VoteRequest`; `snapshot` carries a whole snapshot:
  one JSON line `{vote, meta}`, then the serialized map, without a body
  limit) and
  `/cluster/v1/kv/{get,list,range,sync,txns}` (replies are HTTP 200
  `{"ok": T}` / `{"err": KvError}`); followers forward writes, consistent
  reads, and `sync` to the leader once (`x-vmon-kv-forwarded`). A driver
  serves remote `get`/`list`/`range` after its own read barrier, so remote
  reads are linearizable.
- Read barrier (`sync`): a confirmed leader (§5.5) returns at once, since it
  applied every write it acknowledged. A follower asks the leader for its
  applied revision (`/kv/sync`) and waits (≤ ~8 s) until its own state
  machine has applied that revision; local reads after it observe every
  write acknowledged before the call. The driver store (§7) runs one before
  each read view and transaction attempt.
- Writes: `Kv::txns` proposes one `Command::Txns { now_ms, txns }` entry; the
  state machine applies its txns in order, each with its own result and
  revision. Concurrent callers are not packed into shared entries by a
  queue of ours: with a bounded number of such entries in flight, that
  measured 30–50% fewer writes per second than letting openraft batch the
  appends. Older
  `Command::Txn { now_ms, txn }` entries still replay.
- `range`: keys under `prefix`, ascending (descending with `reverse`),
  strictly after (before) `after`, at most `limit` live entries.
- `PutStamped` writes `{prefix}{stamp}{suffix}` where `stamp` is the commit
  revision zero-padded to 20 digits (`kv::stamp`), a versionstamped key:
  such keys sort in commit order without a shared counter, and all stamped
  ops of one txn share the stamp.
- `--kv-resp-listen` serves the same `Kv` handle over RESP2 (`kv::resp`):
  `AUTH [default] <cluster secret>` first, then `PING`, `QUIT`, `GET`
  (`get_consistent`), `SET key value [NX|XX] [EX s|PX ms]` (one txn,
  `NX`/`XX` → `Missing`/`Exists` compare), `DEL key…` (one `Exists`-guarded
  delete txn per key; a non-UTF-8 key rejects the command before any
  delete), `EXISTS key…`. Consecutive pipelined `SET`/`DEL` commands are
  committed by one `Kv::txns` call (one entry, cut at 1024 txns or 4 MiB of
  keys and values); any other command commits them first, so replies stay in
  order and a pipeline reads its own writes. Before `AUTH`, requests are
  capped at 10 arguments and 16 KiB bulk strings; afterwards at 16 MiB bulk
  strings and 64 MiB of buffered input.
- Semantics: expired keys count as missing; `ModRev{rev: 0}` matches a missing
  key; a txn whose chosen branch changes nothing does not bump the revision;
  `WatchEvent = Put(Entry) | Delete{key, revision}`; a watch channel (capacity
  1024) is closed when its consumer lags, the consumer re-lists. Calls wait up
  to ~8 s for a reachable leader, then fail with `NoLeader`.
- Storage (`<data>/raft/`): the log in two preallocated slot files `log.0`,
  `log.1` (header page with magic + epoch + checksum, then checksummed
  records: entries, truncations, purges; zero-filled to the end, 8 MiB
  steps), `vote.json`, `committed.bin`, `snapshot.bin` (snapshot meta + full
  map; built from a copy of the map, serialized outside the state lock so
  applies only wait for the copy). Open replays the slot with the highest
  valid epoch up to the first undecodable record and zeroes a torn tail.
  Appends overwrite the written zeros in place and are fdatasync'd: size and
  block map never change, so the `fdatasync` needs no filesystem journal
  commit (on ext4 `data=ordered` a commit waits for all other newly
  allocated dirty data on the disk, e.g. template builds' images, which held
  KV writes for over a minute).
  Only growing a slot (zero-fill + fsync) commits the journal. Compaction
  after purges writes the live records into the other slot, zeroes its stale
  tail, syncs, then seals it with the next epoch (a crash before the seal
  keeps the previous slot). A `log.bin`/`committed.json` of earlier versions
  is migrated on open. Vote and snapshots are fsync'd; `committed.bin` is a
  fixed-size checksummed record overwritten in place without fsync (openraft
  only uses it to re-apply logs at startup; a stale or torn value reads as
  unknown and is re-learned), so a KV write costs one `fdatasync`. The
  cluster UUID is written by a `SetClusterId` command (first wins).

#### Journal (`cluster::kv::journal`)

History that only grows (sandbox events, build logs, webhook deliveries)
lives in a raft-replicated append-only journal on disk instead of the
in-memory map.

- `Op::Append { streams, value }` is part of a txn (atomic with its other
  ops) and is applied by every driver's state machine into
  `<data>/raft/journal/`. Each record gets a `seq`, dense from 1 across all
  streams in commit order (from the replicated `KvState.journal` counter),
  and the leader-stamped command time as its record time. One record belongs
  to several streams (written once, indexed per stream). Txns cannot compare
  journal contents.
- Files: `<first seq>.seg` segments of framed records
  (`len u32 | fnv1a64 u64 | payload`, payload `seq | ts_ms | stream count |
  (len | stream)… | value`), sealed past 16 MiB; `<first seq>.idx`, sorted
  `(stream hash, seq, offset)` entries written once a sealed segment is
  fsynced; `holes.json` (skipped or expired seq ranges). Only unindexed
  segments keep an in-memory index.
- Durability: the apply path does not fsync. A maintenance task (every 10 s)
  fsyncs and writes index files; before a raft snapshot is persisted the
  journal is flushed, so records below the snapshot's journal position are
  durable and later ones are rewritten by log replay (appends below the
  journal's next seq are skipped). Open trusts indexed segments, validates
  the rest, truncates at the first torn record and drops later unindexed
  segments.
- Holes: a driver installing a raft snapshot records the skipped seq range;
  the maintenance task copies it from peers (`POST /cluster/v1/kv/journal`,
  believed leader first). Only a peer with no holes of its own can declare a
  range expired. Until the journal is complete, the driver forwards journal
  scans to the leader.
- Reads: `Kv::scan(&Scan { stream, after, limit, reverse })`, local after
  the read barrier (`POST /cluster/v1/kv/scan` for remote handles).
- Retention: `JOURNAL_RETENTION` (30 days); the maintenance task deletes
  whole sealed segments past it (once a minute).

### 5.4 Raft bootstrap and membership (driven by gossip)

- `--bootstrap-expect N` (default 1). A driver with an uninitialized raft waits
  until gossip shows ≥ N alive drivers that all report `raft.cluster_id = None`;
  the driver with the smallest `NodeId` among them initializes raft with
  exactly those N as voters. Others wait to be added.
- A driver seeing any alive peer with `cluster_id = Some(_)` never bootstraps;
  it waits for the leader to add it.
- The leader reconciles membership every 2 s: alive drivers not in the voter
  set → `add_learner` then `change_membership` (promote once caught up);
  voters `Dead`/`Left` in gossip for > `--raft-reap-after` (default 10 min) →
  removed (never below 1 voter).
- `cluster_id` is a UUID chosen at bootstrap and stored in the state machine.

### 5.5 Facade

```rust
pub struct ClusterConfig { pub id: NodeId, pub data_dir: PathBuf, pub roles: Roles,
    pub gossip_bind: SocketAddr,
    pub advertise: Option<Vec<IpAddr>>,  // None: gossip bind IP when specific, else addrs::advertisable(bind ip)
    pub cluster_port: u16,               // cluster listener port on every advertised IP
    pub join: Vec<String>, pub secret: Vec<u8>, pub bootstrap_expect: usize, pub raft_reap_after: Duration }
pub struct Cluster { pub gossip: Gossip, pub kv: Kv }
impl Cluster {
    pub async fn start(cfg: ClusterConfig, meta: MemberMeta) -> anyhow::Result<Cluster>;
    pub fn router(&self) -> axum::Router;                  // /cluster/v1/*, auth applied
    pub fn local_id(&self) -> NodeId;
    pub fn update_meta(&self, f: impl FnOnce(&mut MemberMeta));
    pub fn members(&self) -> Vec<(Member, MemberMeta)>;   // decoded; undecodable skipped
    pub fn cluster_url(&self, id: NodeId) -> Option<String>; // via the member's current route; None if unknown
    pub fn leader(&self) -> tokio::sync::watch::Receiver<Option<NodeId>>; // raft leader (None on node-only)
    pub fn is_leader(&self) -> bool;
    pub async fn shutdown(&self);
}
pub fn require_secret(secret: Arc<[u8]>) -> impl tower::Layer<Route> + Clone; // `router.layer(require_secret(s))`, 401 on mismatch
```

`start` overwrites `meta.roles`, `meta.cluster_port`, and `meta.raft` from the
config; the caller must serve `router()` on `cluster_port` of every advertised
IP (raft peers and KV clients reach drivers there). `router()` is empty on
node-only processes.
`leader()`/`is_leader()` (and the gossiped `RaftStatus.leader`) report this
node only once its leadership is confirmed: committed vote, an applied entry
of its current term, and a quorum ack within 1.5 s. A restarted former leader
that briefly re-establishes its old term is never reported, and a leader is
dropped as soon as it steps down. Replication to a peer that gossip reports
Dead/Left backs off up to 30 s, so openraft logs at most one failure per
~30 s for that peer. When the peer comes back (or restarts on a new address),
the leader points its running replication stream at the gossiped address,
records it in raft membership, and resets the peer's replication backoff
(openraft keeps replication streams across membership changes). Raft RPCs
and KV forwards dial each peer through this process's gossip route
(`meta.cluster_url(&member)`), falling back to the URL recorded in raft
membership only when gossip cannot resolve the peer; the leader rewrites a
recorded URL only when the peer stops advertising it (restart, new
addresses) or revives, not when a route switches.

## 6. KV keyspace

| Key | Value (JSON) | Writer | Purpose |
|---|---|---|---|
| `sbx/<sandboxID>` | `SandboxRoute` | driver | Live catalog: node, team, state, endAt, ingress settings. Present for `running`, `pausing`, `resuming`, `snapshotting`, `migrating` (`killing` only in routes left by older drivers; the reconciler finishes those kills). Absent when paused/killed. |
| `team/<teamID>/sbx/<sandboxID>` | `""` | driver | Admission index (`CountBelow`) for concurrent-sandbox limits. |
| `lock/<name>` | holder (NodeId, `lock/sbx/*`: `<NodeId>/<uuid>` per operation) | driver | TTL leases (`Missing` + `Put{ttl}`, released with `Value` compare): per-sandbox ops (`lock/sbx/<id>`, 60 s, renewed every 20 s), build supervision (`lock/build/<id>`). A TTL runs from the leader's clock at proposal, so renewals are scheduled from the previous write's proposal (not its reply), and a renewal that finds its lease expired re-takes it if no other holder has (a lapse under slow commits is not a takeover). |
| `art/<buildID>/<nodeID>` | `ArtifactInfo` | driver (from node reports) | Which nodes hold a build's artifacts (rootfs, snapshot, cpu baseline). |
| `artbase/<baseBuildID>/<nodeID>/<buildID>` | empty | driver (with `art/`) | The node holds overlay build `<buildID>` and with it the raw base image of `<baseBuildID>` (placement's copy-size estimate, §9.3). |
| `paused/<sandboxID>/remote` | `paused_store::Remote{url, manifest, arch, backend, cpu_baseline, bytes}` | node (through the KV forwarder) | Complete portable paused generation in the object store (§8.2 "Portable pauses"); published by txn only when `paused/<id>/deleted` is missing, no record exists, and `paused/<id>/owner` names the publisher. `bytes` = transferred object bytes. |
| `paused/<sandboxID>/owner` | `NodeId` | driver | Node allowed to publish the pause's generation (written on pause and on a relocating resume): a restarted former holder cannot publish stale state. Deleted on kill. |
| `paused/<sandboxID>/deleted` | `true` (TTL 7 d) | driver | Kill fence: a late upload of a partitioned holder cannot publish after the kill; resume answers 404. |
| `file/<templateID>/<hash>` | `{node: NodeId, size}` | driver | Where a build file-context archive is stored. |
| `node/<nodeID>/status` | `"draining"|"unhealthy"` | driver (admin API) | Admin node status override; absent = ready (`POST /nodes/{id}` with `ready` deletes it). |
| `db/…` | JSON records | driver (`driver::store`) | Durable system of record, §7. |
| journal streams (`ev…`, `blog/…`, `wh/…`, `ci/…`) | JSON records | driver (`driver::store`, `Op::Append`) | History on the on-disk journal (§5.3), not in the map; 30-day retention, §7. |
| `idem/<teamID>/<key>` | `{hash, createdMs, response?}` | driver | `Idempotency-Key` of `POST /v2/sandboxes` (24 h TTL): same body replays the 201, other body → 409 `idempotency_request_mismatch`, pending → 409 `idempotency_in_progress` (422 `idempotency_outcome_unknown` after 10 min). |

```rust
pub struct SandboxRoute { pub team_id: String, pub node_id: NodeId, pub template_id: String,
    pub build_id: String, pub state: RouteState, pub started_at_ms: u64, pub end_at_ms: u64,
    pub auto_pause: bool, pub auto_resume: bool, pub allow_public_traffic: bool,
    pub traffic_token: Option<String>, pub mask_request_host: Option<String>,
    pub https_ports: Vec<u16>, pub vcpus: u32, pub memory_mb: u64, pub envd_version: String }
pub enum RouteState { Running, Pausing, Resuming, Killing, Snapshotting, Migrating }
```

`SandboxRoute` and `ArtifactInfo` are defined in `node::api` (shared DTO module).

## 7. Driver store (KV)

`driver::store::Store` is one struct over the cluster `Kv` handle (drivers use
their raft replica; `vmon admin` uses `Kv::connect` against `--cluster-url`),
with methods grouped by record type, no ORM. Records are serde/JSON values
under `db/<table>/…` keys; secondary indexes and unique constraints are extra
keys under `db/<table>.<index>/…` (empty, an id, or the few fields their scans
filter on), written by the same transaction. Key segments are escaped (`%` →
`%25`, `/` → `%2F`); `<t>` below is a zero-padded µs timestamp, `<seq>` a
zero-padded number. The KV holds records in memory on every driver and
snapshots them to `<data>/raft/`; history goes to the on-disk journal
(§5.3). There are no schema migrations: a record field
added later is `#[serde(default)]`. Timestamps are UTC with millisecond
precision.

- **Reads** (`Store::read` → `Read`) are linearizable: a read barrier
  (`Kv::sync`) first; a follower fetches the leader's applied revision
  (`/cluster/v1/kv/sync`) and waits until it has applied it, so a read sees
  every write acknowledged before it, on any driver.
- **Writes** (`Store::tx` → `Tx`) are optimistic transactions. Every key a
  `Tx` reads becomes a `ModRev` guard (absent keys stay absent); writes are
  staged (`put`, `put_ttl`, `mark` for index keys, `put_stamped`, `delete`,
  `delete_prefix`, `append` for journal records) and `commit()` submits one
  KV txn. `false` means a guard
  was lost to a concurrent writer: the caller reruns its loop on fresh state
  (`store::Error::Contention` after too many losses). Reads in a `Tx` do not
  see its own staged writes.
- **Uniqueness**: one index key per unique value (lower-cased where the value
  compared case-insensitively, e.g. emails, slugs, secret/volume names,
  aliases), guarded by a read or `Compare::Missing`; a conflict surfaces as
  `store::Error::Duplicate` (HTTP 409) or the method's typed outcome.
- **Admission and limits**: an index prefix per counted set, checked locally
  and guarded with `Compare::CountBelow { prefix, limit }`.
- **History** (events, build logs, deliveries): journal records appended
  with `Tx::append` in the same txn as the related KV writes (streams below);
  read with `Read::journal` / `Read::journal_each` (`Scan { stream, after,
  limit, reverse }`) as `Logged { seq, at, value }`. A sandbox event's `seq`
  is its record seq and its timestamp the commit time; the webhook cursor is
  that seq. History is never deleted explicitly: deleting a build or webhook
  makes its streams unreachable (ids are never reused).
- **Retention**: history expires `store::HISTORY_RETENTION` (=
  `JOURNAL_RETENTION`, 30 days) after commit, whole segments at a time;
  webhook payloads advertise `events_ttl_days: 30`. Records of killed
  sandboxes (stripped of their encrypted env, egress policy, and S3
  credentials) stay in the KV with `store::KILLED_SANDBOX_TTL` (7 days);
  readers tolerate expired references.
- **Errors**: `store::Error::Kv` (no leader / unreachable) maps to 503,
  `Duplicate` to 409, `Corrupt`/`Contention` to 500 `database error`.

Keys (each store module's `//!` docs also list the guards of its writes):

| Key | Value | Purpose |
|---|---|---|
| `db/user/<id>` | `User` | Users. |
| `db/user.email/<lower-cased email>` | user id | Unique email. |
| `db/team/<id>` | `Team` (limits, `blocked`, `system`) | Teams. |
| `db/team.slug/<slug>` | team id | Unique slug (`-2`, `-3`, … on collision). |
| `db/member/<team>/<user>` | `{is_default, created_at}` | Membership; default team per user. |
| `db/member.user/<user>/<team>` | empty | A user's teams. |
| `db/apikey/<team>/<id>` | `ApiKeyRow` (encrypted key, mask) | API keys. |
| `db/apikey.hash/<sha256>` | `{team_id, id}` | Auth lookup; unique hash. |
| `db/rtoken/<hash>` | `RefreshTokenRow` | CLI-login refresh tokens; TTL at expiry. |
| `db/rtoken.user/<user>/<hash>` | empty | A user's token family (reuse revokes all); TTL at expiry. |
| `db/template/<id>` | `TemplateRow` | Templates (`template`/`snapshot`/`fork`), live and soft-deleted. |
| `db/template.team/<team>/<kind>/<t>/<id>` | template id | A team's live templates, newest-first listings. |
| `db/template.fork/<id>` | template id | Forks until purged. |
| `db/alias/<namespace>/<alias>` | `AliasRow` | Unique name → template; namespace = team slug, `""` = bare (system teams, below); lower-cased segments. |
| `db/alias.template/<template>/<namespace>/<alias>` | `AliasRow` | A template's names. |
| `db/tag/<template>/<tag>` | `TagRow` | Tag → build. |
| `db/build/<id>` | `BuildRow` | Builds. |
| `db/build.template/<template>/<t>/<id>` | build id | A template's builds (cursor pages, latest build). |
| `db/build.ready/<template>/<t>/<id>` | build id | Latest ready build, `ready_only` listings. |
| `db/build.unfinished/<team>/<kind>/<id>` | build id | `waiting`/`building` builds: concurrency limit (`CountBelow`). |
| `db/build.building/<kind>/<t>/<id>` | build id | Supervisor work list, stale snapshot builds. |
| `db/build.gc/<t>/<id>` | build id | Builds of deleted templates awaiting artifact GC. |
| `db/build.logs/<build>` | stored line count | Idempotent build log appends (lines already in `blog/<build>`). |
| `db/sandbox/<id>` | `SandboxRow` | Sandboxes; killed ones stripped of secrets and kept `KILLED_SANDBOX_TTL`. |
| `db/sandbox.live/<team>/<id>` | empty | Running and paused sandboxes (listings, counts, reconciler, artifact GC). |
| `db/webhook/<id>` | `WebhookRow` | Webhooks (encrypted signature secret, forward-only `last_event_seq`). |
| `db/webhook.team/<team>/<id>` | empty | A team's webhooks. |
| `db/secret/<team>/<id>` | `SecretRow` | Secrets (metadata, current version). |
| `db/secret.name/<team>/<lower-cased name>` | secret id | Unique name per team. |
| `db/secret.version/<team>/<id>/<seq>` | encrypted value | Secret versions. |
| `db/volume/<team>/<id>` | `VolumeRow` | Volumes (node or object store). |
| `db/volume.name/<team>/<lower-cased name>` | volume id | Unique name per team. |
| `db/ci_app/github` | `CiAppRow` (private key, webhook and client secrets encrypted) | The CI GitHub App (§9.7). |
| `db/ci_manifest/<state>` | `CiManifestRow` | Pending app-manifest flow; TTL 1 h. |
| `db/ci_account/<installation>` | `CiAccountRow` | App installation: login, linked team, public-repository policy. |
| `db/ci_job/<job>` | `CiJobRow` | Workflow job by GitHub job id (20 digits; the webhook dedupe key); finished jobs TTL 8 d. |
| `db/ci_job.active/<job>` | empty | Unfinished jobs (controller work list). |
| `db/ci_runner/<name>` | `CiRunnerRow` | JIT runner + its sandbox (`vmon-<job>-<n>`), claim `attempt`; deleted at teardown. |
| `db/ci_recovery/<delivery guid>` | `{attempts}` | Payload fetches of an unhandled webhook delivery (≤ 3); TTL 1 d. |
| `db/ci_delivery/<delivery guid>` | `true` | Webhook delivery vmon handled (never recovered); TTL 25 h. |
| `db/ci_cache/<repo id>/<scope ref>/<key>/<version>` | `CacheEntryRow` (`node::ci_cache::records`) | Actions cache entry (§9.7): state `uploading` (TTL 1 h) or `ready`, archive sha256, size, created/last used. Written by nodes through the KV forwarder; immutable once ready. |
| `db/ci_cache_blob/<sha256>` | `CacheBlobRow` | Archive: size, holder nodes, the entry keys using it; deleted with its last entry or last holder. |
| `db/ci_cache_grant/<sandbox>` | `CacheGrant` | A CI runner sandbox's cache permission: runner, job, and the job's `CacheScope` once resolved; TTL 6 h 20 min, synced by the controller. |

Journal streams (`HISTORY_RETENTION`; segments escaped like keys):

| Stream | Value | Purpose |
|---|---|---|
| `ev` | sandbox event | All lifecycle events in commit order (event `seq` = record seq, timestamp = commit time). |
| `ev/<team>` | (same record) | Team events, webhook cursor, team metrics. |
| `ev/<team>/<sandbox>` | (same record) | One sandbox's events. |
| `blog/<build>` | `LogRow` | Build log lines. |
| `wh/<webhook>` | `DeliveryRow` (`ts` = commit time) | Every delivery attempt of a webhook (stats). |
| `wh/<webhook>/event/<event>` | (same record) | One event's attempts. |
| `wh/<webhook>/groups` | (same record, first attempts only) | Delivery groups in order of first attempt; the deliveries cursor is a group record's seq. A first attempt repeated after a leader change counts only if it is the event's earliest record. |
| `ci/job/<job>` | `CiEvent` | A CI job's state/reason changes (`GET /admin/ci/jobs/{id}` `events`). |
| `ci/deliveries` | `CiDelivery` | Every CI webhook received, with its outcome. |

`fork` templates are the hidden templates behind `POST /sandboxes/{id}/fork`:
soft-deleted as soon as the fork's children are started or the fork failed,
hard-deleted with their builds once artifact GC collected them. Template spawn
counts are counted in memory when a create resolves the template and written
by one background task per driver, one update per template at a time, so
creates never contend on the template record. Team metrics derive running
counts from created/resumed (+1) and paused/killed (−1) events.

**Default templates and bare aliases.** The SDKs default to the unqualified
aliases `base`, `code-interpreter-v1`, `desktop` and `mcp-gateway`, which
upstream are public bare (non-namespaced) aliases of E2B's own team. Here a
bare alias is held only by a public template of a *system team*
(`Team::system`, `vmon admin create-team --system` / `set-system` /
`unset-system`): publishing one of its templates (`PATCH /v2/templates/{id}`
or the v1 `PATCH`, `public: true`) claims a free bare alias for each of the
template's names; unpublishing, deleting the template, or unsetting the
system flag releases them, and setting the flag claims them for the team's
already-public templates. Ordinary teams' publishes only toggle `public`
(upstream's v1 publish lets any team claim bare aliases; reserving them keeps
a squatter from hijacking `base`). Resolution of an unqualified reference
tries the caller's namespace before bare aliases, so a team's own `base`
shadows the default. `templates/build.py` builds and publishes the default
templates as the system team (`templates/SOURCES.md`).

**`mcp-gateway` template** (`templates/mcp-gateway/`; upstream's is not
public). Debian `e2bdev/base` + Docker engine (docker-ce, overlay2, started
before the template snapshot) + docker/mcp-gateway `v0.44.1` (`docker mcp`
plugin, sha256-pinned) + our Python gateway (`gateway/`, `mcp==1.30.0`) in
`/opt/mcp-gateway`. `mcp-gateway --config '<json>'` (what the SDKs run as root
after `Sandbox.create(mcp=…)`) validates the config, writes
`/etc/mcp-gateway/{.token,config.json}` (0600), starts the detached daemon
(log `/var/log/mcp-gateway/gateway.log`, state `/run/mcp-gateway/status.json`)
and exits 0 once every backend is ready, non-zero on any backend failure, or
0 after 55 s with the HTTP endpoint up and slow backends still starting
(clients get `notifications/*/list_changed`). The daemon serves MCP
Streamable HTTP on `:50005/mcp` (`Authorization: Bearer <token>`, else 401)
and merges the tools/prompts/resources of its stdio backends (first
configured wins on a name clash): one `docker mcp gateway run
--transport=stdio --long-lived` for all catalog servers, and one process per
`github/<owner>/<repo>` entry (shallow clone into
`/home/user/mcp-servers/<owner>/<repo>`, `installCmd` once per clone,
`runCmd` over stdio; both via `bash -l -c` as `user`). Catalog ids/fields of
the SDK's `McpServer` type (`spec/e2b/sdk/spec/mcp-server.json`) map to Docker
MCP Catalog (v3) servers via `x-dockerHubUrl` and to their secrets/config by
normalized name (exact, then suffix, then the only remaining setting).
`mcp-gateway pull <ids…>` (`Template.add_mcp_server`) pulls catalog images,
running a temporary `dockerd` when PID 1 is the agent (build steps). Needs the
`kernel/` guest kernel (Docker requirements).

## 8. Node

### 8.1 Data layout (`--data-dir`, default `/var/lib/vmon` for root on Linux, else `$HOME/.vmon`)

```
node-id
raft/                         (drivers) log.0, log.1, vote.json, committed.bin, snapshot.bin
raft/journal/                 (drivers) history journal: <seq>.seg, <seq>.idx, holes.json
files/<templateID>/<hash>.tar (build file contexts; nodes, located through KV `file/<templateID>/<hash>`)
cache/oci/blobs/sha256/<hex>  (pulled layers, shared)
builds/<buildID>/             rootfs.ext4 (raw; a block overlay + rootfs.ext4.base for snapshot, stacked fromTemplate and regenerated builds), snapshot/ (vmm snapshot dir), meta.json (ArtifactMeta), manifest.json, build.log, console-*.log
cache/steps/<layerKey>/       step-cache layers (rootfs.ext4 [+ rootfs.ext4.base for stacked builds] + layer.json); .<layerKey>.* = in-flight stores and displaced entries
cache/context/<templateID>/<hash>/  extracted COPY file contexts
sandboxes/<sandboxID>/        rootfs.img (block overlay) + rootfs.img.base (hard link of its raw base), console.log (serial), console.vmm.log, metrics.jsonl,
                              meta.json (SandboxMeta, 0600), snap/ (live --snapshot-root; snap/base = hard-linked RAM base), net-policy.json (user-net)
paused/<sandboxID>/           snapshot/ (+ base/ when it is a delta) + rootfs.img + rootfs.img.base + boot-init.json + committed (durability marker)
                              (paused sandbox state; a pause fetched from the object store has a raw rootfs.img instead of the base link)
paused/<sandboxID>.upload/    staging of a running object-store upload (meta.json, boot-init.json, rootfs.blk, rootfs.blk.json)
                              (a lazily resumed sandbox's dir holds instead: rootfs.img (remote sector overlay), rootfs.cache,
                              rootfs.blk.json, rootfs.remote.json, pages/ (Linux page caches))
paused/<sandboxID>.adopt/     staging of a running handover adoption (paused/…, console.log, metrics.jsonl; swept at node start)
volumes/<volumeID>/           volume contents (or --volumes-dir on shared storage)
gpu-quarantine.json           GPUs that need a host reboot and those VMs were started with ({bootId, gpus: {address: sandbox}, inUse: {address: sandbox}}; ignored after a host reboot)
lock                          held by the running vmon process; a second one on this directory refuses to start
```

Unix sockets (`api.sock`, `agent.sock`) live under `--run-dir` (default
`$XDG_RUNTIME_DIR/vmon` or `/tmp/vmon-<uid>`), one short dir per VM, to stay
under the 104-byte macOS `sun_path` limit. Nodes may share it: each VM's dir
names the node that launched it in `owner`, and a node ends only leftover VMs
of its own.

### 8.2 VM runtime

- Launch = self-exec `current_exe() vmm …` (see `vmm` CLI). Every VM gets
  `--api-sock`, `--agent-sock`, `--snapshot-root`, `--rng`, a rootfs CoW
  overlay (`--disk-overlay-of <build rootfs> --rootfs <sandbox>/rootfs.img`),
  and networking (§8.4).
- Sandbox disks are VMM block overlays (`vmm::disk_overlay`), independent of
  the host filesystem: written 4 KiB clusters live at their own offset in
  the sparse overlay file, everything else is read from the raw base, which
  is the hard link `<overlay>.base` (the node creates it before launch so a
  privilege-dropped VMM never needs `link`); an allocation bitmap and footer
  sit past the disk end. Link counts keep a base alive after its template is
  deleted; moving/removing a disk always moves/removes both files. An overlay
  of an overlay (resume, creates from snapshot builds) clones the source's
  data + bitmap (reflink, else its allocated extents: O(written data)) onto
  the same raw base, so chains never form. Bases are never written. Guest
  flushes on these overlays skip the host fsync (the disk is VMM-private);
  the VMM persists the bitmap whenever the device quiesces (pause/snapshot)
  and when it closes the disk, and the node fdatasyncs a paused disk in the
  background.
  `--rootfs` on an existing overlay serves it in place with durable flushes
  (stacked build VMs, §8.6); disk-only recovery points and `fromTemplate`
  builds that grow the disk materialize a raw image.
- Create from template = `--fork-from builds/<id>/snapshot` (CoW memory, see
  next item) — the template snapshot captured with `startCmd` running. Every
  fork hard-links the snapshot whose memory file it maps (the selected
  generation's three files) to `snap/base` (the RAM base).
- Forked/restored RAM (`vmm::os::hugemem`, Linux): when the VMM can reserve
  2 MiB hugetlb pages and the kernel has userfaultfd `WP_ASYNC` and
  `PAGEMAP_SCAN` (6.7+), RAM is private 2 MiB hugetlb memory filled on first
  touch, one 2 MiB chunk at a time, from the memory file by a userfaultfd
  thread (uffd created before the privilege drop). Each chunk is installed
  write-protected; the kernel clears the bit on the first write, and
  `PAGEMAP_SCAN` reports written huge pages as the pause-delta candidates.
  KVM then maps 2 MiB stage-2 entries: the first command after create
  takes ~40 stage-2 faults instead of ~2000 (nested KVM: ~23 → ~4.5 ms, like
  later commands). Trade-offs: no page-cache sharing between forks of a
  template (each sandbox reserves its whole RAM in huge pages, as on E2B);
  a full snapshot (fork) fills every unpopulated chunk first (fork ×1
  ~+150 ms), and pause candidates are 2 MiB-granular (pause ~+12 ms).
  Otherwise (no huge pages, KSM, zram/remote pager, VFIO) RAM is a 4 KiB
  `MAP_PRIVATE` mapping of the memory file shared through the page cache.
  Huge pages come from the host's hugetlb pool: `vmon serve
  --hugepage-pool-mb N` (`VMON_HUGEPAGE_POOL_MB`, default 0 = leave the host
  alone) sets `vm.nr_hugepages` at node start, as E2B deployments do. A VM
  whose RAM the pool cannot cover falls back to 4 KiB pages; surplus pages
  (`vm.nr_overcommit_hugepages`) also work but can stall a create for
  seconds in direct compaction on a fragmented host.
- Pause = `pause` → `snapshot {name: "pause", base: "base"}` (plain
  `snapshot` without a RAM base, e.g. after a cold boot) → SIGKILL (a macOS VM
  quits first, so its slot is free only once Apple's VM is gone); the
  snapshot moves to `paused/<id>/snapshot`, the RAM base to
  `paused/<id>/base`, and the rootfs overlay to `paused/<id>/rootfs.img`;
  `paused/<id>/boot-init.json` records the build's kernel `init=` (carried
  over from the previous pause, else from the local build), so cold resumes
  and uploads of a sandbox running on a node without its build (off-holder
  resume, handover) never need the build. A
  delta against the RAM base stores only pages that differ from it: the VMM
  takes candidates from `/proc/self/pagemap` (private copies of the
  `MAP_PRIVATE` base mapping; fd opened before the privilege drop) and
  verifies each against the base, so cost scales with pages written since
  the fork, not guest RAM. Reaping the VMM and egress/TAP teardown run after
  the reply. So does the commit, which holds the sandbox's operation lock
  (a resume or kill waits for it): fdatasync the overlay disk and the boot
  init, fsync the renamed-in directory entries, then create and fsync
  `paused/<id>/committed`.
  Restart recovery keeps a paused sandbox only with that marker (memory and
  disk are then a durable pair) and drops it otherwise; a resume the node
  answers with 404 marks the sandbox killed.
- Resume = `--fork-from paused/<id>/snapshot` (a delta maps
  `paused/<id>/base` privately and copies its pages on top) with
  `--disk-overlay-of paused/<id>/rootfs.img`; the RAM base (`paused/<id>/base`
  for a delta, else the snapshot itself) is re-linked to `snap/base`. On
  success the paused dir is kept until the next pause or kill (fork maps it
  privately); a macOS guest's is deleted, because nothing maps it.
- Portable pauses (`--object-store`/`VMON_OBJECT_STORE` =
  `s3://bucket/prefix` or `http(s)://endpoint/bucket/prefix`; endpoint,
  region and credentials from `VMON_S3_ENDPOINT`/`VMON_S3_REGION`/
  `VMON_S3_ACCESS_KEY`+`VMON_S3_SECRET_KEY` or the AWS environment and
  workload role; client `vmon_cloud::s3::S3Client`). Nodes with a store
  advertise the `object-store` feature. Without it pauses stay node-local.
  After the commit marker, a background task (`node::paused_store`) uploads
  one generation to `<store>/paused/<id>/<uuid>/`: `meta.json` (SandboxMeta
  without the envd token), `boot-init.json`, the disk as a dense block image
  `rootfs.blk` + `rootfs.blk.json` (`node::block_image`, also the lazy
  `--rootfs-remote-*` format), `snapshot/…` and — unless it is the very
  template snapshot (same inode) *and* that build is published in the
  object store (the manifest then names `ram_base_build`; until then the
  pause carries its own base) — `base/…` as packed sparse extents (§8.5 artifact
  format), parts up to 4 in flight, and `manifest.json`
  (`PausedManifest`) last. Only then is `paused/<id>/remote` published
  (txn, under the sandbox's operation lock). Failures leave the local pause
  usable; a failed, cancelled or unpublishable attempt deletes its objects.
  Resume, kill and the next pause cancel and join the task first; a pause
  first removes a stale record (record, then objects), and a resume retires
  the consumed generation in the background. Restart recovery re-uploads a
  committed pause this node owns when no record exists.
- Off-holder resume: `ResumeSandbox.remote` (+ the driver's `meta`,
  `artifact_sources`). A node without the sandbox adopts it from `meta`,
  fetches the generation into a staged dir (digest-verified, sparse; the
  block image decoded into a raw `rootfs.img`; snapshot/base skipped for a
  cold boot), links the template snapshot as `base/` when the manifest says
  so (fetching the build from `artifact_sources` if needed), commits, and
  resumes normally; `boot-init.json` cold-boots without the template. Any
  failure forgets the adopted sandbox again.
- Lazy off-holder resume (`node::lazy_resume`; `--lazy-resume`,
  `VMON_LAZY_RESUME`, default true; falls back to the full fetch above on any
  error, including a failed lazy boot). The node fetches only `meta.json`,
  `boot-init.json`, the snapshot state (and on macOS its memory files) and
  `rootfs.blk.json`, pins `rootfs.blk`'s `ETag` (HEAD), pre-signs a 7-day GET
  URL, and boots with `Disk::Remote` = `--rootfs <sandbox>/rootfs.img
  --rootfs-remote-url <presigned> --rootfs-remote-cache rootfs.cache
  --rootfs-remote-index rootfs.blk.json --rootfs-remote-size --rootfs-remote-etag`
  (sidecar `rootfs.remote.json` names store, key, ETag, size). The VMM's
  remote block device (Linux and macOS; synchronous positioned I/O on the
  device worker) fetches each 1 MiB zstd frame by HTTP range on first touch
  into the sparse cache; guest writes go to the private sector overlay.
  Linux restores RAM lazily too: `Boot::RemotePages` = `--restore
  paused/<id>/snapshot --remote-page-url http://127.0.0.1:<port>/pages`
  (token in `VMON_REMOTE_PAGE_TOKEN`) served by a per-VM loopback
  `PageServer` that maps full-image page indexes onto the delta bitmap, the
  delta memory object and the base (local template snapshot, else the
  `base/` object), reading packed-sparse objects in 1 MiB chunks through a
  sparse cache (`<sandbox>/pages/`); `read_snapshot_metadata` accepts delta
  snapshots for this. macOS (no userfaultfd) downloads memory and forks.
  After a lazy resume only the KV record is retired: the generation's
  objects back the live disk. The next pause materializes the disk while the
  VM is still paused (`vmm::materialize_remote_disk`: overlay sectors over
  cached blocks, untouched blocks fetched in ≤ 8 MiB batched ranges pinned to
  the ETag) into `paused/<id>/rootfs.img`, then `lazy_resume::release`
  deletes the lazy files and the consumed generation; snapshot-as-template
  materializes the same way; kill/exit (`finish`) releases too. Limits: a
  pre-signed URL expires after 7 days (blocks first touched later fail with
  I/O errors); a node restart orphans a Linux page server (the adopted VM
  dies on its next remote page fault); block fetches stall the VM's shared
  device worker for their duration.
- Handover (`node::sandbox::handover`; offline migration, the driver's
  drain): the source pauses with `PauseSandbox.handover` — a normal pause
  that never starts the object-store upload — and serves the committed state:
  `GET /sandboxes/{id}/handover` (waits for the commit under the operation
  lock; 409 unless paused and committed, 400 for macOS) lists every regular file under
  `paused/<id>/` except `committed` and dot/`*.tmp` files, as `paused/…`, plus
  `console.log` and `metrics.jsonl`, each as an `ArtifactFile` (extents +
  extent digest). A file that is the same inode as a file of the sandbox's
  build (the template RAM base under `base/`, the raw disk base
  `rootfs.img.base`) takes the build manifest's entry and names it as
  `build_file`; the rest is hashed. The manifest is cached on the sandbox
  until the next pause or until a listed file changes (device, inode, size,
  mtime). `GET /sandboxes/{id}/handover/{path}` streams a listed file's
  extents. The target (`POST /sandboxes/{id}/adopt`, `AdoptSandbox{meta,
  source, artifact_sources}`; 409 if it knows the sandbox; runs to completion
  like resume) pulls the manifest from `source`, makes sure it holds the
  build (fetched from `artifact_sources`; on failure everything comes from
  the source), and stages every file in `paused/<id>.adopt/`: a `build_file`
  whose local copy holds the same content is hard-linked from
  `builds/<buildID>/` (an identical manifest entry, else
  `sparse::matches`: the local file read at the source's extents hashes to
  its digest and is zero elsewhere — nodes' copies of a build differ in
  holes, and a regenerated snapshot differs in content), everything else
  fetched sparse and
  digest-verified (paths outside `paused/…` and the two logs are rejected
  before anything is written). It then replaces `sandboxes/<id>/` with the
  driver's `meta` and the logs, moves the state to `paused/<id>/`, and
  commits it (`committed` last). It never uploads to the object store; any
  failure removes the staging, sandbox and paused dirs (peer failures answer
  502 `unreachable`, digest mismatches 500 `internal`). A plain resume then
  boots the local state. Once the driver moved route and record,
  `DELETE /sandboxes/{id}/paused` on the source deletes only its paused copy
  (paused dir, upload staging, lazy files; console/metrics stay as after a
  kill) and forgets the sandbox, leaving KV records and objects alone.
- Snapshot-as-template (E2B `POST /sandboxes/{id}/snapshots`) = pause +
  snapshot + resume of the source, then the snapshot dir and a frozen rootfs
  overlay clone (with its base link) become `builds/<newBuildID>/`. Its
  `ArtifactMeta` keeps the source build's defaults, boot init, `startCmd`/
  `readyCmd` and agent digest, so cold boots, snapshot regeneration and
  `fromTemplate` builds start the service like the source template's (the
  source build must be local: 404 otherwise).
- Fork (E2B `POST /sandboxes/{id}/fork`) = snapshot-as-template into a hidden
  build, then N creates from it on the same node.
- Kill (`DELETE /sandboxes/{id}`) = SIGKILL the VMM, drop the sandbox from
  the table (capacity and `GET /sandboxes` at once) and reply; reaping the
  VMM, egress rules, TAP release, and disk/paused-state removal finish in the
  background under the sandbox's operation lock (after a node restart,
  recovery cleans up what they did not reach).
- Create and resume run to completion even when the driver's request is
  dropped (timeout, driver restart): a half-booted VMM would escape the
  table; an unwanted finished sandbox is killed by the reconciler.
- After every create/resume: GC4 `hello`, `reseed` after every memory
  restore (fork, resume; also the source resume of snapshot-as-template —
  forks of one snapshot would otherwise share kernel CRNG state; a failure
  only warns), `net_config` (TAP lease on Linux;
  `10.0.2.15/24 gw 10.0.2.2 dns 10.0.2.3` on user-net — guests run no DHCP
  client), virtio-fs volume `mount`s on cold boots, egress `attach`, then
  envd `POST /init` through the tunnel (retry every 5 ms, 50 ms per try,
  10 s budget, fresh timestamp each try, `X-Access-Token` header) with
  `{envVars, accessToken, timestamp, defaultUser, defaultWorkdir, caBundle,
  sandboxId, templateId}`; the `X-Envd-Version` reply header becomes
  `SandboxInfo.envd_version`.
- A fork inherits the snapshot's device set (devices cannot be added and
  every snapshotted virtio-fs tag needs a binding), so creates with
  `volumeMounts` cold-boot the template rootfs (`init=` from the build's
  `boot_init`), and template snapshots are captured without virtio-fs shares.
- Every cold boot (volumes, GPUs, no usable snapshot, filesystem-only
  resumes) then starts the template's service the way its snapshot captured
  it (`build::start_service`, shared with §8.6 step 4): after envd `/init`,
  the build's `startCmd` runs in the background (template user, workdir and
  env; `bash -l -c` when the guest has `/bin/bash`) and `readyCmd` is polled at
  once, then after pauses that double from 50 ms to 2 s (≤ 10 min, `sleep 20`
  without one; ≤ 4 min in macOS guests, because each of their creates waits for
  it and the driver gives a create or resume 8 min, up to 3 min of which are
  the boot); a start command that exits non-zero before the service is ready,
  or a failing ready command, fails the boot. Without local build metadata (a fetched pause
  whose build is not on this node) no start command runs.
- GPUs (`node::gpu`, Linux): every capacity tick discovers the assignable
  units under `/sys/bus/pci/devices` — NVIDIA (`0x10de`) display-class
  (`0x03xxxx`) functions: a whole GPU (a PF without `virtfn*` VFs) or an
  SR-IOV VF with a vGPU profile (`physfn`, `nvidia/current_vgpu_type` ≠ 0) —
  and publishes them as `NodeCapacity.gpus` (`GpuInfo{address, model (from
  pci.ids, else "NVIDIA 10de:<device>"), sandbox (holder), problem}`). The
  first problem wins: quarantined (below); a PF not on `vfio-pci`, without
  an IOMMU group, or whose group has a member other than an unbound,
  `vfio-pci` or `pcieport`-bridge function (VFs skip these three, like the
  VMM); no single `vfio-dev/vfio<N>` with its `/dev/vfio/devices/vfio<N>`;
  no `/dev/iommu`; a device node the node user cannot open read/write; no
  guest driver bundle (`--gpu-driver`/`VMON_GPU_DRIVER`, else
  `vmon-nvidia-<arch>/` beside `vmon_bin`, else `target/kernel/` of a dev
  tree); a bundle whose `manifest.json` `kernel` differs from the release of
  the node's guest kernel (bzImage header / `Linux version` banner); a
  non-x86_64 host. `CreateSandbox.gpus`/`ResumeSandbox.gpus` (≤ 8) reserve
  that many units all-or-nothing before anything else (`busy` otherwise);
  `SandboxMeta.gpus` records them while the VMM runs and restart recovery
  re-reserves them for an adopted VMM. A GPU sandbox always cold-boots (no
  fork, no lazy resume) with `--vfio-gpu /sys/bus/pci/devices/<BDF>` per
  unit, `--vm-uuid` (version-8 UUID from SHA-256 of the sandbox ID, stable
  across resumes), `--boot-mode direct`, and the bundle as read-only
  `--volume vmon_gpu:<bundle>:ro` (so at most 7 volumes); the VMM opens the
  devices and lifts `RLIMIT_MEMLOCK` before dropping to `--vmm-user`.
  Memory pause/snapshot answer 400 `gpu_memory_snapshot`. Before a GPU VMM
  stops (kill, filesystem-only pause, failed boot) the node sends GC4
  `gpu_release` (30 s); the GPUs are freed once the VMM is reaped, so a
  pause returns only after that. A GPU whose VM exited without a successful
  release (release failure, crash, guest poweroff, hard deadline, failed
  launch, a VMM that a restarted node does not adopt, cut-off boots included)
  is quarantined with problem `needs host
  reboot: VM exited without releasing the GPU` in `gpu-quarantine.json`
  keyed by `/proc/sys/kernel/random/boot_id`: it survives node restarts and
  clears with the host reboot that actually resets the GPU (Blackwell GSP
  state survives FLR; the node never issues bus resets). `Node::shutdown`
  leaves GPU VMMs running like any other.
- Nested virtualization (x86_64): the vmon kernel builds KVM in
  (`kernel/config/x86_64.config`) and the VMM passes the host's VMX/SVM
  CPUID bits through, so on hosts with nested KVM (`kvm_intel nested=1`,
  `kvm_amd nested=1`) every sandbox has `/dev/kvm`. Every x86_64 guest boot
  (`artifacts::base_cmdline`: template builds, the unpack initramfs, cold
  boots; the VMM's default command line) passes `kvm.enable_virt_at_load=0`:
  the guest's KVM turns VMX/SVM on with its first VM and off after its last,
  so template and pause snapshots capture it off. Snapshots do not carry KVM
  nested state (`KVM_GET/SET_NESTED_STATE`); instead `arch::state::save_vcpu`
  refuses (`NestedVirtualizationActive`, control code
  `nested_virtualization_active`) while a vCPU is in VMX operation (Intel:
  KVM keeps the VMXON region outside the architectural state), has `CLGI` in
  effect, runs or is about to run a nested guest, or KVM reports state past
  the header. AMD SVM enabled with no nested guest running is captured: KVM's
  state is then `EFER.SVME` (sregs) plus `VM_HSAVE_PA`, a migration MSR
  restored after the sregs (snapshots without it restore it as 0); without a
  captured `VM_HSAVE_PA` it is refused. So on AMD a guest kernel that enables
  SVM at load, or a sandbox whose VMs are halted at that instant, pauses
  normally, while a pause during a running nested guest is refused. The
  VM stays paused; the node resumes it and answers 409
  `nested_virtualization_active` to the memory pause or snapshot
  (snapshot-as-template, fork, handover pause), which the driver returns as
  409 with that `error_code`; a reaper `autoPause` that fails this way, like
  any whose memory cannot be saved, pauses filesystem-only and kills only if
  that fails too, and a template build whose start command leaves VMs running
  fails. In-place VMM `pause`/`resume` keep
  working. `IA32_FEATURE_CONTROL` (Intel) is a migration MSR, so restored
  vCPUs keep VMXON allowed. The VMM integration tests boot their guests with
  the same flag (`tests/common::cmdline`), so they snapshot when they run
  nested in a sandbox. Snapshots captured by earlier vmon releases
  (virtualization on from boot, no feature-control MSR) restore with the
  guest's KVM believing VMX/SVM is on (Intel: its first `KVM_CREATE_VCPU`
  oopses the guest in `kvm_spurious_fault`; AMD: the first VM run ends the
  sandbox VMM with `shutdown`): such templates must be rebuilt
  before their sandboxes can run VMs; their pauses are not refused.
- The VMM hard deadline (`extend`) is kept at `endAt + 60 s` as a safety net;
  the driver is the authority for timeouts.
- Boot concurrency is bounded (`--boot-concurrency`, default 4 × CPUs).
- Readiness = control `ping`, then GC4 `hello` within the VM's ready budget
  (`VmSpec.ready_timeout`; the template VM gets 5 min); `hello` may use the
  whole remaining budget (a systemd boot on a busy host starts envd late).
- Control socket (`--api-sock`): the VMM runs one request at a time. A
  request it has not started within 60 s is withdrawn (`busy`, never run
  later); a started one is answered when it finishes. Quick methods have a
  30 s client timeout; `snapshot` waits without one (writing and fsyncing
  guest RAM takes minutes on a contended disk) and ends with the VMM's reply
  or exit.
- Restart recovery: on start the node scans `sandboxes/`, reconnects to live
  VMM sockets (resuming a guest that a cut-off pause or snapshot left paused),
  kills orphans whose VMM is gone, ends its own VMs that a cut-off create or
  resume left running, leaves a sandbox with unreadable `meta.json` alone (its
  VM ends at its deadline), sends user-net VMMs the freshly compiled filter,
  and reports its sandbox set to
  the driver reconciler via `GET /node/v1/sandboxes`. A macOS guest is adopted
  on its VMM alone: its agent may be restarting with the guest, so it is
  connected later. VMMs run in their own
  process group and survive `Node::shutdown` / a node restart by design.
- A VMM that exits on its own (guest poweroff, hard deadline, crash) is
  cleaned up by the node (TAP, egress, disks, paused state) and dropped from
  `GET /sandboxes`; the reconciler then marks it killed.
- Killed sandboxes keep `console.log` + `metrics.jsonl` (served by the
  metrics/logs routes) for 7 days, then their directory is deleted. So does a
  macOS sandbox that ended because its pause could not be stored; its guest's
  disk, auxiliary storage and identity stay there with them.
  A create writes `meta.json` without fsync (only a node process restart
  reads it, and the page cache survives that; a host crash also ends the
  VMM), so the reply never waits for a filesystem journal commit; a create
  whose `meta.json` cannot be written fails. A sandbox directory whose
  `meta.json` is missing or does not decode is deleted 7 days after its last
  change. Every later update (pause, resume, deadline, network, kill) writes
  it durably.
- Node configuration (`node::NodeConfig`, built by `vmon serve`): `data_dir`,
  `run_dir`, `kernel: Option<PathBuf>` (None = the vmon kernel from
  `kernel/`: `vmon-kernel-<arch>` beside `vmon_bin` (release assets), else
  `target/kernel/<Image-aarch64|bzImage-x86_64>` in the nearest ancestor of
  `vmon_bin`'s directory; last resort the pinned cloud-hypervisor kernel,
  downloaded and sha256-verified into `<data>/assets/` with a WARN, which
  lacks netfilter/IPv6/bridge/NFS — see `kernel/README.md`), `agent: Option<PathBuf>` (None =
  `vmon-agent-<arch>` beside `vmon_bin`, else `<exe>/../../target/test-assets/`;
  must be a static ELF for the guest arch), `gpu_driver: Option<PathBuf>`
  (guest NVIDIA driver bundle; None = `vmon-nvidia-<arch>/` beside
  `vmon_bin`, else `target/kernel/` in a dev tree), `vmon_bin` (`current_exe()`),
  `boot_concurrency` (0 = 4 × CPUs), `max_parallel_builds` (0 = 2),
  `step_cache_mb` (0 = 10% of the data dir's filesystem),
  `net_mode` (`user|tap|auto`), `net_pool`, `volumes_dir: Option<PathBuf>`,
  `shared_volumes`, `capacity: CapacityOverrides{cpus, memory_mb}`,
  `cluster_secret`, `vmm_user: Option<(uid, gid)>` (Linux root: VMMs drop to
  it; root without it runs VMMs with `--no-sandbox`), `egress_internal_allow`,
  `guest_dns: Vec<Ipv4Addr>` (`--guest-dns`/`VMON_GUEST_DNS`: TAP guests'
  resolvers, empty = `8.8.8.8`, `1.1.1.1`; ignored with a warning on user-net),
  `registry_mirror: Option<String>` (`--registry-mirror`/`VMON_REGISTRY_MIRROR`:
  Docker Hub pull-through mirror tried first for anonymous `docker.io` base
  images, falling back to Docker Hub), `object_store:
  Option<vmon_cloud::s3::S3Client>` (`--object-store`, connected once by
  `vmon serve` and shared with the driver role; `Node::object_store()`).
  `Node::start(config, cluster)`, `Node::router()` (`/node/v1/*` behind
  `require_secret`; excludes `/cluster/v1`), `Node::shutdown()`.

### 8.3 GC4 additions (agent ↔ node)

Transport: the VMM's virtio-console offers `VIRTIO_CONSOLE_F_MULTIPORT` with
two generic ports: id 0 named `vmon.gc4` (queues 0/1 = port rx/tx, 2/3 =
control) and id 1 named `vmon.log` (queues 4/5), whose guest output the VMM
appends to its stdout (the sandbox `console.log`, same sink as the UART). The
agent and envd write their `vmon-log:` lines there once it appears (one VM
exit per line instead of one port-IO exit per byte on `/dev/console`, ~400
per envd command), falling back to `/dev/console` before that or when another
process holds the port. The guest sees a plain character device (`/dev/vportNp0`, found via
`/sys/class/virtio-ports/*/name`; the agent waits up to 10 s for it) instead
of the `hvc0` tty, whose line discipline capped host → guest bytes near
50 MB/s. The device answers `DEVICE_READY` with `DEVICE_ADD(0)`,
`DEVICE_ADD(1)` and `PORT_READY(n)` with `PORT_OPEN(n,1)` then `PORT_NAME`;
its host ends never close. RX doorbells are suppressed unless the device is starved for guest
buffers with input pending. Snapshots from before multiport (driver did not
negotiate it) restore as the legacy single `hvc0` console on two queues.
The agent writes each frame with one `write` (one virtqueue buffer); the
port takes at most 32 KiB per buffer.

Existing frames: `REQ=1, STDIN=2, STDOUT=3, STDERR=4, EXIT=5, RESP=6, KILL=7`.
New frames for byte streams (TCP tunnels):

| Type | Dir | Payload |
|---|---|---|
| `REQ reseed` | node → agent | `{bytes: base64}` of exactly 64 host CSPRNG bytes; Linux `RNDADDENTROPY` (512 bits) then `RNDRESEEDCRNG`; RESP `{ok:true}` or `{ok:false, error, errno}` (ENOSYS off Linux) |
| `DATA=8` | both | raw bytes for stream `id` |
| `WINDOW=9` | both | `u32 LE` additional bytes the sender of WINDOW is willing to receive |
| `CLOSE=10` | both | empty = half-close (no more DATA from sender); non-empty = UTF-8 abort reason (stream reset) |

`REQ {op:"tcp_connect", port, host?="127.0.0.1", window}` opens stream `id`.
Agent replies `RESP {ok:true, window}` or `{ok:false, error, errno}`
(`ECONNREFUSED` ⇒ "port is not open"). Each side may have at most `window`
un-credited bytes in flight; receivers grant credit with `WINDOW` after
writing data to the socket (initial window 1 MiB). Streams end when both
directions are half-closed or on abort. Credit-based flow control prevents
head-of-line blocking of the shared channel.

Every request op is a variant of `vmon_agent::proto::Op` (wire name, fields
and reply documented per variant). The guest dispatcher matches it
exhaustively, and host callers send `AgentClient::request(Op::…, args)`, so op
names never appear as string literals. Ops added for vibemon: `tcp_connect`
(above), `oci_unpack` (OCI layer tars incl. whiteouts/ownership/xattrs),
`provision` (§8.6), `set_time`, `reseed`, `gpu_release`, `poweroff`; build
steps use `exec` and `fs_write`. `gpu_release` SIGKILLs every guest process
holding `/dev/nvidia*` and unloads the NVIDIA driver, replying `{ok:true}`
only once it is unloaded (or was never loaded):
a GPU whose VM exits with the driver loaded keeps its GSP firmware running,
VFIO's function-level reset does not stop it, and the next VM cannot boot the
GPU. GPU guest bring-up (agent `gpu.rs`): when an NVIDIA display-class PCI
function is present, the agent mounts the driver bundle (virtio-fs tag
`vmon_gpu`, built by `kernel/nvidia.sh`) read-only at `/run/vmon/gpu`, loads
`nvidia.ko` + `nvidia-uvm.ko`, creates `/dev/nvidia*`, and registers the
libraries with `ldconfig` before envd serves.

### 8.4 Networking

| Platform | Default | Egress policy |
|---|---|---|
| Linux | TAP per sandbox (`--net tap`), /30 lease from `--net-pool` (default `172.20.0.0/16`), NAT via iptables; requires root or CAP_NET_ADMIN (without it, `--net auto` starts a node that rejects creates; `--net tap` fails at startup). A pool of ready TAPs (addressed, up, NAT rules, the lease's connection mark `CONNMARK --set-mark <index+1>` in mangle `PREROUTING`, and the egress hooks with closed policy chains; one per boot slot, at most 32) is created after restart recovery — idle `vmon<N>` TAPs no recovered sandbox holds are removed first — and refilled in the background up to that target; creates/resumes take a ready TAP. A TAP whose VM exited and whose policy chains were reset to closed has its guest's conntrack entries flushed (one ctnetlink `IPCTNL_MSG_CT_DELETE` filtered by `CTA_MARK`/`CTA_MARK_MASK`, no conntrack-tools) and returns to the pool while it holds fewer than twice the target (torn down otherwise, so a create/kill cycle neither refills nor tears down). TAP teardown (pool full, startup sweep, shutdown, adopted or template-build TAPs) removes the egress rules, NAT rules, and device and flushes the mark's conntrack entries. Template-build VMs get a fresh TAP without egress hooks (unrestricted). `Node::shutdown` removes the idle ones. Guests resolve through `8.8.8.8` and `1.1.1.1` (the host IP is firewalled off) unless `--guest-dns`/`VMON_GUEST_DNS` lists 1–3 distinct IPv4 resolvers (`net::validate_guest_dns`, at node start; `NetManager::new` takes the list): the agent writes them to `/etc/resolv.conf` on every `net_config`. A listed resolver inside an always-denied range (a LAN resolver) must also be covered by `--egress-internal-allow`, which exempts it on every port; nothing is exempted implicitly. | Guest TCP is redirected (iptables `REDIRECT`) to the node's transparent egress proxy, which implements E2B semantics: domain allow (Host on :80, SNI on :443), CIDR allow/deny, private ranges always denied, SOCKS5 `egressProxy`, HTTPS header `rules` via MITM with a per-node CA installed into the guest at `/init`. UDP/ICMP: the same CIDR rules and private ranges via per-TAP iptables chains (when `allowOut` has domains the guest resolvers are implicitly allowed so DNS works under deny-all: the `--guest-dns` list, or `8.8.8.8` when unset — `Compiled::compile(policy, internal, nameservers)`). Per-TAP hooks are installed and removed as one `iptables-restore --noflush` transaction per binary after one `-S` listing per table (no per-rule `iptables` spawns), off the request path; attaching a sandbox to a pooled TAP is one add-only `iptables-restore` that inserts its policy above the closed chain's `-j DROP` (made unreachable by the entry chain's final `-g vmon-u-<tap>`; commits that delete rules cost 7–15 ms under nested KVM, add-only ones ~1.5 ms), and detaching resets the chains to closed in the background. |
| macOS | user-mode NAT (`--net user`, libslirp in the VMM) | VMM user-net packet filter (`vmon vmm --user-net-policy <json>`, replaced live by control method `set_net_policy {policy}`): CIDR allow/deny + private ranges (incl. the slirp gateway, i.e. host loopback) on new TCP flows (SYN; established flows survive updates) and per UDP/ICMP packet. `allowOut` domains: the filter snoops answers of the slirp resolver (10.0.2.3) for allowed patterns and admits the answered IPs on TCP 80/443 only, TTL-bounded (60 s–1 h) in a capped table; addresses learned from other resolvers (DoH, 8.8.8.8, …) never unlock domains. `rules` and `egressProxy` need a node with feature `egress-proxy` (Linux); placement rejects otherwise with `sandbox_no_compatible_node`. |

Node hooks (`node::egress`): `Egress::start(EgressConfig{data_dir,
internal_allow, nameservers, proxy_port})`, `features()`, `ca_bundle()` (→
`GuestInit.ca_bundle`), `user_net_args(policy_path, &policy)` (every `--net
user` launch incl. fork/resume; also needs `--net user`), `attach(id,
EgressNet::{User{api_sock} | Tap{tap, host_ip, guest_ip}}, &policy)`,
`update(id, &policy)` (PUT `/network`), `detach(id)`. The driver validates and
canonicalizes API input with `node::egress::policy::{validate, normalize}`.
On Linux each TAP carries nat `PREROUTING` REDIRECT, `INPUT` (accept the
proxy port, drop the rest) and a `FORWARD` jump into per-TAP UDP/ICMP CIDR
chains; `NetManager::set_egress(egress)` lets the TAP pool install them with
`Egress::prepare_tap(tap)` (chains closed until a sandbox attaches) and
remove them with `Egress::remove_tap(tap)` on TAP teardown. `attach` then
only adds the policy rules (TAPs without this process's hooks, i.e. adopted
during recovery, get the full install) and runs concurrently with the
guest's GC4 `net_config`, `update` replaces the chains, and release resets
them to closed. The CA lives in `<data_dir>/egress/`.

Guest ports are never reached through the guest network: ingress uses GC4
`tcp_connect` tunnels, so localhost-bound guest services work and no inbound
NAT is needed on any platform.

### 8.5 Node API (`/node/v1`, cluster listener, bearer = cluster secret)

DTOs in `node::api` (serde, camelCase). Client: `node::client::NodeClient`.

| Method | Path | Body → Response |
|---|---|---|
| POST | `/sandboxes` | `CreateSandbox` → `SandboxInfo` (201) |
| GET | `/sandboxes` | → `Vec<SandboxInfo>` |
| GET | `/sandboxes/{id}` | → `SandboxInfo` |
| DELETE | `/sandboxes/{id}` | kill + delete paused state (teardown continues after the reply) → 204 |
| POST | `/sandboxes/{id}/pause` | `PauseSandbox{memory, handover?}` → `SandboxInfo` (`handover`: no object-store upload; a peer adopts the state). Runs to completion even if the request breaks off; repeated on a paused sandbox it changes nothing and returns its info |
| POST | `/sandboxes/{id}/resume` | `ResumeSandbox` → `SandboxInfo` |
| POST | `/sandboxes/{id}/adopt` | `AdoptSandbox{meta, source, artifactSources}` → `SandboxInfo` (paused); pulls `source`'s paused state (§8.2 Handover); 409 if known, 502 `unreachable` (source failed) |
| GET | `/sandboxes/{id}/handover` | → `HandoverManifest{buildId, files:[{path,size,sha256,extents,buildFile?}]}`; 409 unless paused and committed |
| GET | `/sandboxes/{id}/handover/{path}` | stream a manifest file's extents, concatenated; 404 for unlisted paths |
| DELETE | `/sandboxes/{id}/paused` | drop this node's paused copy and forget the sandbox (no KV/object-store changes) → 204; 409 if running |
| POST | `/sandboxes/{id}/deadline` | `{endAtMs}` → 204 |
| PUT | `/sandboxes/{id}/network` | `NetworkPolicy` → 204 |
| POST | `/sandboxes/{id}/snapshot` | `SnapshotSandbox{buildId}` → `ArtifactInfo` |
| GET | `/sandboxes/{id}/metrics?start&end` | → `Vec<MetricSample>` |
| GET | `/sandboxes/{id}/logs?cursor&limit&direction&level&search` | → `Vec<LogEntry>` |
| POST | `/sandboxes/{id}/processes` | `StartProcess{cmd, args, envs, cwd?, user?}` → `ProcessStarted{pid}` (201): envd `process.Process/Start` (Connect JSON stream read up to the `start` event; user via Basic auth, stdin `/dev/null`, no `Connect-Timeout-Ms`), then the connection closes and the process keeps running; 409 paused, 502 `unreachable` (envd refused or failed) |
| GET (Upgrade) | `/sandboxes/{id}/tunnel/{port}` | `Upgrade: vmon-tunnel` → 101, raw bytes ↔ guest `127.0.0.1:port`; 502 `{code:"port_closed"}` (guest refused) / 502 `unreachable` (agent failure) / 409 `conflict` (paused) / 404 |
| POST | `/builds` | `StartBuild` → 202 |
| GET | `/builds/{id}?logsOffset` | → `BuildStatus{status, logs, reason, artifact}` |
| DELETE | `/builds/{id}` | cancel → 204 |
| GET | `/artifacts/{buildId}/manifest` | → `ArtifactManifest{files:[{path,size,sha256,extents}]}` (`extents` = data extents `[offset,len]` via `SEEK_DATA`/`SEEK_HOLE`; `sha256` = SHA-256 over each extent as `offset‖len‖bytes`, then the size) |
| GET | `/artifacts/{buildId}/files/{path}` | stream file (Range supported); `?sparse=true` streams only the manifest's extents, concatenated (peer fetch: O(data), destination stays sparse). `Accept-Encoding: zstd` (sent by peer fetches) → `Content-Encoding: zstd`, one level-3 frame with content checksum, no `Content-Length`; ranges and requests without it get the bytes as they are |
| POST | `/artifacts/{buildId}/prefetch` | `PrefetchArtifact{sources}` (cluster URLs) → 202 at once; copies the build here in the background (below). Nodes predating it answer 404 |
| DELETE | `/artifacts/{buildId}` | GC: cancels a build of that id still running here and waits for it, then deletes `builds/<buildId>/` → 204 |
| PUT | `/files/{templateId}/{hash}` | build file-context archive upload (driver → node) |
| GET | `/files/{templateId}/{hash}` | fetch archive (peer/builder) |
| POST/DELETE | `/volumes/{id}` | create/delete volume dir |
| ANY | `/volumes/{id}/content/{*path}` | volume-content operations (§9.6) |

Builds in the object store (`--object-store`): after every commit (build
ready, peer fetch, snapshot-as-build, fork build) the holder publishes the
build to `<store>/builds/<buildID>/` unless `builds/<buildID>/manifest.json`
already exists: every file of the peer manifest as packed sparse extents
under its path, then the `ArtifactManifest` as `manifest.json`
(`node::artifacts::published`). `ArtifactStore::fetch` falls back to it
when no peer in `artifact_sources` serves the build (same verification and
snapshot-compatibility selection as a peer fetch), so a build survives the
loss of every node holding it; the driver accepts a create whose build has
no live holder when its published manifest exists (no KV record: the
manifest object itself is the record). Artifact GC of deleted templates
also deletes `builds/<buildID>/`.

```rust
pub struct CreateSandbox { pub sandbox_id: String, pub team_id: String, pub template_id: String,
    pub build_id: String, pub artifact_sources: Vec<NodeId>, // nodes holding the build, best first
    pub vcpus: u32, pub memory_mb: u64, pub disk_mb: u64, pub end_at_ms: u64,
    pub env_vars: BTreeMap<String, String>, pub envd_access_token: String,
    pub default_user: Option<String>, pub default_workdir: Option<String>,
    pub network: NetworkPolicy, pub volume_mounts: Vec<VolumeMount>, pub metadata: BTreeMap<String,String>,
    pub cold_boot: bool,    // true = boot rootfs fresh (resume memory:false / no snapshot)
    pub gpus: u32 }         // GPUs to reserve (≤ 8; implies cold boot; too few free → busy)
pub struct ResumeSandbox { pub end_at_ms: u64, pub init: GuestInit, pub network: NetworkPolicy,
    pub volume_mounts: Vec<VolumeMount>, pub cold_boot: bool,
    pub remote: Option<paused_store::Remote>,   // published generation (object store)
    pub meta: Option<SandboxMeta>,              // authoritative metadata for adoption
    pub artifact_sources: Vec<NodeId>,          // template holders (cold boot, RAM base)
    pub gpus: u32 }                             // as CreateSandbox::gpus
pub struct NetworkPolicy { pub allow_out: Vec<String>, pub deny_out: Vec<String>,
    pub egress_proxy: Option<EgressProxy>, pub rules: BTreeMap<String, Vec<NetworkRule>> }
pub struct SandboxInfo { pub sandbox_id: String, pub state: String /* running|paused */,
    pub build_id: String, pub vcpus: u32, pub memory_mb: u64, pub disk_mb: u64,
    pub started_at_ms: u64, pub end_at_ms: u64, pub envd_version: String }
pub struct StartBuild { pub build_id: String, pub template_id: String, pub team_id: String,
    pub from: BuildBase /* Image{image, registry: Option<RegistryAuth>} | Build{build_id, sources: Vec<NodeId>} */,
    pub steps: Vec<BuildStep>, pub start_cmd: Option<String>, pub ready_cmd: Option<String>,
    pub vcpus: u32, pub memory_mb: u64, pub disk_mb: u64, pub file_sources: Vec<NodeId>,
    pub force: bool }
pub struct BuildStep { pub kind: String, pub args: Vec<String>, pub files_hash: Option<String>, pub force: bool }
pub struct ArtifactInfo { pub build_id: String, pub node_id: NodeId, pub arch: String, pub backend: String,
    pub cpu_baseline: String, pub has_snapshot: bool, pub bytes: u64,
    pub base_build_id: Option<String>, // build whose raw rootfs is rootfs.ext4.base (overlay builds)
    pub base_bytes: u64,               // allocated bytes of rootfs.ext4.base, counted in `bytes`
    pub envd_version: String,
    pub default_user: String, pub default_workdir: Option<String>, pub env: BTreeMap<String,String> }
```

Peer sources (`artifact_sources`, `file_sources`, `BuildBase::Build.sources`)
are node ids: the driver picks the holders, and the fetching node resolves
each id at the API boundary (`server::Peers`, `Cluster::cluster_url`) to the
route it reaches that peer at, so transfers prefer its LAN path; ids unknown
to its gossip are skipped. Prefetch sources are cluster URLs.

### 8.6 Template build pipeline (node)

1. **Base**: `fromImage` → pull via the node's OCI registry client (Docker
   Registry v2 + bearer token flow; `fromImageRegistry` registry/aws/gcp auth)
   into `cache/oci`; `fromTemplate` → fetch the base build's artifacts.
2. **Unpack VM** (fromImage only): host `mkfs.ext4` an empty sparse disk of
   `disk_mb`; boot kernel + generated initramfs (agent as `/init`) with the
   disk as `/dev/vda` and the layer dir shared read-only over virtio-fs; GC4
   `oci_unpack` + `provision` (agent copied to `/usr/bin/envd`, `/etc/hosts`,
   `/etc/hostname` = `vibemon`, resolv.conf) + `poweroff`. Ownership, setuid bits, xattrs,
   device nodes, and whiteouts are applied by the guest kernel, never by the
   host.
3. **Base phase** (upstream `provision.sh` + distro profiles, vendored under
   `spec/e2b/infra/packages/orchestrator/pkg/template/build/phases/`): boot the
   rootfs with the agent as PID 1, detect the distro from `/etc/os-release`,
   install the profile's packages (systemd/OpenRC, sudo, chrony, ssh, curl,
   git, iptables, …), register the agent as the `envd` service, link
   `/usr/sbin/init` to the distro init. Unknown distros keep the agent as PID 1.
   apt installs run `apt-get update` first; a failed install on sources using
   `deb.debian.org`/`security.debian.org` switches them to `archive.debian.org`
   (end-of-life releases) and retries once.
   Template and sandbox boots use `init=/usr/sbin/init` (or
   `init=/usr/bin/envd`), recorded as `ArtifactMeta.boot_init`.
4. **Steps** (same VM as step 3: agent as PID 1, network, guest clock set
   via GC4 `set_time`; sized like the template VM, at least 2 vCPUs and
   1 GiB, while the unpack VM always runs at that minimum): the
   file-context share (archives fetched from
   `file_sources` and extracted on the host into
   `cache/context/<templateID>/<hash>/`) is mounted read-only; steps run
   through GC4 `exec` (`RUN` via `/bin/bash -l -c` or `sh` as the step user,
   `COPY` with owner/mode, `ENV`/`WORKDIR`/`USER` recorded into the
   template's envd defaults). Step cache (`cache/steps/<key>/`): chained
   SHA-256 over (base digest, provisioning fingerprint, agent digest, each
   layer) → resume from the deepest cached layer below the first `force`d
   one. Then GC4 `poweroff`. The cache keeps at most 48 layers within
   `--step-cache-mb` of allocated disk (default 10% of the data
   filesystem), evicting the least recently stored or restored first; a
   layer being restored is pinned against eviction and replacement. A
   store runs to completion on a blocking thread even when its build is
   cancelled, so its staging directory never leaks; staging left by a
   node restart is removed at startup.
5. **Template snapshot** (fresh boot with the distro init, network, no
   virtio-fs shares, the build's vCPUs/memory, `--snapshot-root
   builds/<id>`): upstream `configure.sh` (`/.e2b`, user `user` with sudo,
   `/code`), envd `/init`, start `startCmd` in the background, poll
   `readyCmd` (§8.2; default `sleep 20` when only `startCmd`
   is set), `fs_sync`, VMM `pause` + `snapshot` (`builds/<id>/snapshot`),
   `quit`.
6. Record `meta.json`; report `ArtifactInfo`; logs stream into `build.log`
   (served by `GET /builds/{id}`).

**Stacked builds.** A `fromTemplate` build's rootfs is a one-level block
overlay over its *root*'s raw image: a raw parent is the root (its
`rootfs.ext4` becomes the hard-linked `rootfs.ext4.base`, O(1)); an overlay
parent is cloned (data + bitmap, reflink when possible) onto its own raw
base, so overlays never chain. Steps and the template snapshot run on the
overlay in place (`Disk::Direct`), and the build commits `rootfs.ext4` +
`rootfs.ext4.base` with `ArtifactInfo.base_build_id` = the root (the
parent's own `base_build_id` when the parent is an overlay; `None` when that
parent came from a node that did not record it). Its step-cache layers are
overlays on the same base (keys carry `;overlay`, apart from raw layers; a
paused intermediate layer is kept only when the overlay file reflinks), and
the shared base is not charged to the cache budget. A build re-roots as a
raw image (`base_build_id` `None`, logged in `build.log`) when
- it asks for a larger `disk_mb` than the parent's: the parent is
  materialized and grown with host `e2fsck`/`resize2fs` (an overlay is the
  size of its base);
- after the steps its overlay holds more data (written clusters) than its
  base allocates (`pipeline::outgrows_base`): children stacked on it would
  carry more in their overlays than they share, so it becomes the root they
  stack on.

Raw images are never written after commit, so a build's raw image is
byte-identical on every node holding it (overlays and sandbox disks link it
by inode, and other nodes reuse it by `base_build_id`). Snapshot
regeneration of a raw build therefore first turns its `rootfs.ext4` into an
empty overlay over the unchanged raw image (O(1)) and records
`base_build_id` = the build itself. Deleting a build only drops its links: a
base lives on while any overlay links it.

A failed or cancelled build keeps only its logs (rootfs, snapshot, meta and
manifest are removed). At startup the node does the same for build
directories without `meta.json` (builds cut off by the restart) and removes
hidden `.trash-*`/`.incoming-*` directories of interrupted deletions and
peer fetches. A cancelled build VM launch kills the half-started VMM, and a
VM of a previous node process ends at startup. A build whose VM ends other
than by its guest's shutdown fails: its disk may lack writes.

Other nodes fetch artifacts lazily from `artifact_sources` when asked to
create a sandbox. A snapshot is only reused when `arch`, `backend` and
`cpu_baseline` match; otherwise the node reruns step 5 (without
`configure.sh`) locally from the rootfs (template snapshot regeneration, on
an overlay: see stacked builds above).

A fetch (`ArtifactStore::fetch`) offers zstd and decompresses a
`Content-Encoding: zstd` body, reading older peers' plain bodies as before;
verification is always over the decompressed extents (manifest digests). For
an overlay build (manifest lists `rootfs.ext4.base`) the node first looks
for that raw image locally: a held build's raw image (`rootfs.ext4` of a raw
build, else its `rootfs.ext4.base`) of the same size whose local manifest
entry equals the wanted one, or that belongs to the manifest's
`base_build_id` (the raw build itself or any build stacked on it). It
hard-links the candidate into the staging directory and, unless the manifest
entry proved it, compares it byte for byte (`sparse::matches`: copies differ
in hole layout between nodes) before skipping the download; matches are
remembered per inode for the process lifetime. Staging and the single-rename
install are unchanged.

Prefetch (`POST /artifacts/{id}/prefetch`, `ArtifactStore::prefetch`): a
build held here or already queued is a no-op; otherwise a background task,
one at a time per node, reads the manifest from the first source serving
it, skips (warning) when the data to transfer (minus a reusable local base)
would leave less than 10 GiB free on the data disk, and else runs
`Builder::ensure` like a create would (per-build lock, fetch, snapshot
regeneration when incompatible), so a create of the build joins it.

Step 4's user phase and sandbox defaults follow `StartBuild.template_version`,
which the driver picks from the client's `User-Agent`: an `e2b-js-sdk` or
`e2b-python-sdk` below 2.3.0 selects v2.0, anything else v2.1
(`driver::builds::names::template_version_from_user_agent`).

### 8.8 S3 filesystems (`node::s3fs`)

Bring-your-own-bucket mounts (`CreateSandbox`/`ResumeSandbox.s3_mounts`)
and object-store volumes (`VolumeMount.object_store`) are VMM remote
virtio-fs devices (`--remote-fs <tag>:<sock>[:rw]`, tags `s3_<i>`: user
mounts first, then volumes, so a request always yields the same device
set). One proxy per sandbox serves every tag on
`<run-dir>/<id>-s3/fs<n>.sock` (dir 0711, socket 0666); credentials never
enter the guest. The VMM device stays synchronous and stateless (path-based
protocol, inode table only in snapshots); the proxy owns all state.

- **Protocol** (`vmm::remotefs::proto`): read-only devices send
  `stat/list/read`; `:rw` devices also send `create/mkdir/write
  (REQ_DATA frame: u32 JSON length + JSON + bytes)/setattr/sync{release}/
  unlink/rmdir/rename{noreplace}`. Stat/list replies may carry
  `mode/uid/gid`; a writable device revalidates (`attr_valid=0`) listed
  entries without them. Read-only devices keep their original behavior
  (synthesized `0555` root, `0444`/`0555` defaults, 5 s TTL, `EROFS`);
  writable ones use 1 s TTLs, `EPERM` for links/symlinks, `EOPNOTSUPP` for
  `fallocate`, `EINVAL` for `RENAME_EXCHANGE`. Writability comes from the
  launch flag, never the snapshot.
- **Layout** (`s3fs::bucket`, shared with the driver's volume-content API):
  file = object, directory = `dir/` marker or implicit prefix, POSIX
  attributes in s3fs-fuse metadata (`mode` decimal `st_mode`, `uid`, `gid`,
  `mtime`), so buckets interoperate with s3fs/rclone-style tools. Stat =
  HEAD file → HEAD marker → 1-key list; stat/list cached for the TTL; bytes
  in a 32 MiB per-mount LRU of 1 MiB chunks keyed by ETag (`If-Match`
  ranged GETs; sequential reads prefetch one chunk).
- **Modes**: `ro` = read-only device + `ro` guest mount (lazy: only touched
  chunks are fetched). `overlay` = `:rw` device mounted read-only as the
  lower of a guest overlayfs (`/var/lib/vmon/s3/<tag>/{lower,upper,work}` on
  the sandbox disk; survives pause, gone at kill; the upper root takes the
  lower root's mode/owner); the proxy shows everything `0777`/`0666` and
  rejects mutations (`EROFS`). `writeback` = `:rw` device: the first
  write/truncate stages the file in a sparse local file
  (`<sandbox>/s3fs/<n>-<tag>/`), hydrating only the chunks a partial write
  or read needs; `close`/`fsync` upload the whole file (multipart above
  8 MiB) with its metadata, waiting at most 1 s (larger uploads finish in
  the background, so the VM's shared device thread never stalls long);
  release drops clean staging; rename = flush + server-side copy + delete
  (directories key by key, ≤ 10 000 keys else `EXDEV`); removing a
  directory's last child first writes the parent's marker. Objects without
  metadata show `0666`/`0777` owned by root. Chosen over guest-side FUSE
  (e.g. s3fs in the guest) because credentials stay on the host and the
  same proxy serves ro, overlay, and writeback.
- **Lifecycle**: boot attaches the proxy and appends the `--remote-fs`
  flags; cold boots mount in the guest (`mount`/`mount_overlay`); pause
  flushes all uploads after `vm.pause()` (before the snapshot, so a resume
  elsewhere sees them) and stops the proxy; resume/fork re-attach from the
  request; kill and VMM exit flush (≤ 5 min) then drop staging. A create
  forks the template snapshot only when its recorded S3 tags
  (`s3-tags.json`, written by `snapshot` with memory) equal the requested
  ones, else cold-boots. The mount list (with credentials) is kept 0600 in
  the sandbox dir so a restarted node re-serves adopted VMMs on the same
  socket path (staged, not yet uploaded changes of the dead process are
  lost).
- **Consistency**: last writer wins per object; no cross-node locking;
  other sandboxes see changes after their upload and ≤ 1 s TTL.
- **Security**: user mounts without credentials are anonymous (never the
  node's identity); endpoints resolving to loopback/private/link-local
  addresses are refused unless `--s3-mounts-allow-private`. Mount traffic is
  host-side and not subject to the sandbox egress policy.

### 8.9 ovnfs call device (`vmm::devices::ovnfs`)

`vmon vmm --ovnfs <SOCK>` (absolute path of an ovnfs daemon's kernel-share
socket, at most once; Linux and macOS hosts) maps the call page of ovnfs's
`kmod/ovnfs_wire.h` at `layout::OVNFS_MMIO_BASE` (arm64 `0x0910_0000`,
x86_64 `0xefff_0000`), where the guest's `ovnfs.ko` finds it. Without the
flag nothing is mapped there.

- **Registers**: `INFO` (64-bit read: magic, version, port count) and one
  64-bit doorbell per vCPU (capped at the page's 480). Each doorbell is its
  own bus device with its own lock and daemon connection, so a call on one
  port never waits for a call on another.
- **Call**: a 64-bit doorbell write carries the guest address of a
  `struct ovnfs_call`. The trapping vCPU thread validates it (segment count,
  every segment inside one guest RAM region, request and reply each within
  `OVNFS_MAX_FRAME`), `writev`s the request as one `__le32`-length-prefixed
  frame straight from guest RAM, reads the reply frame straight into the
  reply segments (marking them in the host-write dirty bitmap), writes
  `status`/`reply_len` and resumes the guest. Statuses are Linux errnos:
  `EINVAL` malformed call, `EMSGSIZE` reply larger than the segments (drained,
  connection kept), `ENOTCONN` daemon unreachable, `EIO` I/O error or timeout.
  Other widths and offsets are ignored; reads other than `INFO` return zero.
- **Connections**: dialed on first use with 30 s send/receive timeouts (a
  hung daemon delays a pause by at most that per transfer); a failed
  connection is closed, and a call that could not dial or found its
  connection broken before any reply byte is re-dialed once. Timeouts and
  failures mid-reply are never resent. Send and receive buffers are raised
  to 2 MiB (halving down to 256 KiB where the host refuses), so a 1 MiB
  payload is not handed over in 8 KiB pieces. After the request, the vCPU
  thread polls for the first reply byte (`MSG_DONTWAIT`) for up to 50 µs
  before it sleeps in a blocking receive: the vCPU is stalled either way, and
  small replies arrive within that window.
- **Snapshots**: the device has no state. Boot, restore and fork build it
  from the flag on their own command line, so a snapshot taken with it
  restores with or without it. Under `--jail` the socket is bind-mounted like
  `--remote-fs` sockets.
- **Metrics**: `ovnfs.calls`, `ovnfs.call_ns` (trap to reply in guest
  memory), `ovnfs.send_ns` (handing requests to the socket),
  `ovnfs.reply_wait_ns` (request sent to first reply byte) and
  `ovnfs.spin_hits` (replies that arrived while polling).

### 8.10 macOS guests (`vmm::vz`)

`vmon vmm --macos-guest` runs one macOS guest on Apple's
Virtualization.framework (Apple Silicon hosts). HVF cannot boot macOS: it needs
Apple's platform device model, which only the framework provides.
`node/tests/macos_vm.rs` drives it on a real guest.

- **Process contract**: same as the Linux VMM: control socket, `agent.sock`
  with the `SYNC` readiness rule, `status.json`, exit reasons,
  `--user-net-policy` and `set_net_policy`. `snapshot` with a `base`,
  `disk_snapshot` and `rearm_owner_lease` are refused with `bad_request`.
- **Inputs**: `--disk` (raw image), `--aux` (the framework's auxiliary
  storage) and `--identity` (JSON `{hardwareModel, machineId}`, base64). The
  hardware model belongs to the installed disk. A missing `machineId` is
  created and saved before the first boot, so every guest gets its own.
- **Agent channel**: the guest agent listens on vsock port 4904
  (`proto::AGENT_VSOCK_PORT`) and the VMM connects, again whenever the stream
  ends. It ends the stream when its host client leaves, so every client starts
  on a clean frame boundary; the agent's sessions outlive the stream. The agent
  sends SYNC only once envd owns port 49983, on loopback too; otherwise it exits
  and launchd restarts it. Host clients see the same single-client channel as on
  Linux. A VMM whose network or agent bridge fails for good ends with reason
  `killed`.
- **Network**: the NIC is a datagram socket pair whose host end feeds
  `UserNet`, so the user-mode NAT and egress filter of §8.4 apply unchanged.
- **Saved state**: `snapshot` writes `net.state`, then `state.vzvmsave` (its
  presence marks the snapshot complete); `--restore DIR` resumes it. The state
  opens only on the Mac and user account that wrote it, with the same disk,
  identity, MAC and sizes: no forks, no migration, no remote paging.
- **Host requirements**: the binary needs the
  `com.apple.security.virtualization` entitlement (`hvf.entitlements`). The
  user must be logged in on the Mac. Restoring saved memory also needs that
  session's screen unlocked: macOS answers "permission denied" otherwise, which
  the VMM reports as `macos_permission_denied`. Saving
  may still succeed while it is locked, and the lock state cannot be read
  reliably (a sleeping display counts as locked even with the lock off), so the
  operator decides: only a node with `--macos-memory-pause` saves memory. Others
  answer `macos_memory_pause` (400), and automatic pauses keep the files only.
- **Slots** (`node::macos::MacosSlots`): `--macos-slots` (0–2, default 0)
  bounds the guests a node runs, since Apple allows two per Mac and the
  framework refuses a third. Every boot takes a slot first, and the task that
  waits for the VMM process holds it, so it is free exactly when the guest is
  gone. A create or resume without a free one is `busy`. A build waits for
  one before it counts as building, and takes it only when its VM is about to
  start. Builds and sandboxes take turns: a slot a sandbox frees goes to the
  oldest waiting build, and one a build frees is left to sandboxes for 20 s,
  longer than a queued CI job's retry. An adopted guest takes its slot back
  after a node restart, or runs on uncounted if the node now has fewer slots.
- **Trust**: the source of `vmon macos-image` and its owner are untrusted. Root
  opens each source file once, without following links, builds the image in a
  staging directory only root can enter, and mounts the disk `nosuid,nodev`.
  The directories above an image must be writable by root alone. Prepared
  images are open to every team. No guest starts without an egress filter:
  build VMs get the default policy, since user-mode NAT opens connections as
  the node's own user and would otherwise reach the Mac's loopback services.
- **Images** (`node::macos::image`): `vmon macos-image` prepares one from a
  stopped VM in Tart's layout: it clones the disk, mounts the clone's data
  volume, adds the guest agent (`/usr/local/libexec/vmon-agent`) and its
  LaunchDaemon, and writes `image.json` last. It needs root, because both
  files must be root-owned in the guest; the node then only clones the image
  and runs unprivileged.
- **Builds**: `ArtifactInfo.guest_os = macos` marks a build whose
  `rootfs.ext4` is a raw macOS disk, with `aux.img` and `identity.json`
  beside it, and peers copy all three. It has no memory snapshot, so creates
  always cold-boot. Its tens of GiB are hashed once, when somebody first asks
  the building node for the manifest; a node that fetched the build keeps the
  hashes it verified. They never go to the object store.
- **Template builds** (`node::build::macos`): `fromImage: macos:<name>` names
  a prepared image in the node's `--macos-images` directory, which the node
  advertises as feature `macos-image:<name>`; `fromTemplate` works from any
  macOS build. One VM on a clone of the base runs every step and shuts down. A
  second one, on a clone that is thrown away, checks the start and ready
  commands, so nothing they write is in the template. macOS builds are limited
  by the slots, not by `--max-builds`. `COPY` files come through a read-only
  virtio-fs share. There is no step cache, and no memory snapshot, so every
  sandbox boots and runs the start command itself. The default user is the
  image's account; upstream's `USER user` phase does not run. Accounts, homes
  and modes use macOS tools in the step scripts (`BuildContext::guest_os`).
- **Sandboxes** (`GuestFiles`): a create clones the build's files (an APFS
  clone, so instant) and drops the machine ID, which gives each guest its own.
  A pause moves the files and the saved state to `paused/<id>/`; a resume
  clones them back with the machine ID kept. Paused state never uploads, so
  only the same node can resume it, and migration and forks are refused. A
  snapshot of a running sandbox becomes a build with its disk only. Volumes,
  bucket mounts and GPUs are refused by the driver.

### 8.7 Metrics and logs

- Every 5 s per running sandbox: envd `GET /metrics` via tunnel →
  `metrics.jsonl` (retained 7 days after end).
- Sandbox logs: VMM console output (kernel + agent JSON log lines prefixed
  `vmon-log:`) parsed into `LogEntry{timestamp, level, message, fields}`.
  envd logs every process start and end as upstream does (`logger=process`,
  `event_type=process_start|process_end`). These lines go through a
  1024-line queue drained by a writer thread, so a slow or flooded serial
  console never stalls envd; overflow is dropped and counted in a later
  `warn` line. The v1 `GET /sandboxes/{id}/logs`
  `line` is the raw JSON form of the entry (`{…fields, level, message}`),
  which `e2b sandbox logs` parses.

## 9. Driver

### 9.1 API

Every operation in `spec/e2b/infra/spec/openapi.yml` is served
(`docs/src/reference/e2b-compat.md` lists status per operation). Errors are
`{"code": <http status>, "message": "...", "error_code"?: "..."}`.
Pagination: `limit` (≤ 100) + `nextToken`, cursor in `X-Next-Token`.

Admin dashboard API (vmon extensions, `X-Admin-Token`; the static panel is
served at `/dashboard/` on the public listeners):

- `GET /admin/cluster`: `clusterID`, `localID`, every gossip member sorted by
  id (`hostname`, `addrs` (every advertised IP, in the order this driver
  holds them), `state`, `roles`, `version`, `startedAt`, `clusterURL` (via
  this driver's current route), `publicURL`, `raft` for drivers, `node` for
  nodes: `GET /nodes` status precedence, capacity, `cpuModel`, `cachedBuilds`
  count, this driver's create counters, `gpus: [{address, model, sandbox,
  problem}]`, `macosSlots`, `macosUsed`), and
  `history`: the driver's in-memory fleet samples (every 5 s, newest 720,
  oldest first; `nodes` and capacity sums over alive node members, `starts` =
  `sandbox.lifecycle.created|resumed` events since the previous sample via an
  event `seq` cursor; a store error yields `starts: 0`).
- `GET /admin/teams`: every team (limits, `blocked`, `system`) with its
  running/paused `sandboxes` counts from the store, sorted by name.
- `DELETE /admin/teams/{teamID}[?force=true]` (`admin::delete_team`; also
  `DELETE /driver/v1/teams/{id|slug}` on the cluster listener, bearer =
  cluster secret, for `vmon admin delete-team`): without `force`, 409 for a
  system team or while the team has live sandboxes (store rows plus
  `team/<t>/sbx/*` admissions) or unfinished builds, naming them. Then it
  blocks the team (rechecking the blockers without `force`), kills its
  sandboxes (503 if any kill fails), cancels its unfinished builds,
  soft-deletes its templates (`builds::delete_template`), deletes its
  volumes with their data, secrets, webhooks, and API keys (evicting them
  from this driver's auth cache), and finally `Store::delete_team` removes
  the memberships, the `db/team.slug` index, and the team. Every step is
  idempotent, so a rerun finishes a failed delete. Answers the counts
  removed.
- `GET /admin/sandboxes`: every team's running/paused sandboxes, newest
  first (`state` CSV, `team`, `limit` 1..=1000 default 500, `nextToken` /
  `X-Next-Token` as `/v2/sandboxes`); `ListedSandbox` fields plus `teamID`,
  `teamName`, `nodeID` (route node, else the row's), and `gpus` (count).
  Live state overlays the KV routes as in `/v2/sandboxes`, read once per
  request. `id=<sandboxID>`
  returns just that sandbox (`[row]`, or `[]` when killed, unknown, hidden,
  or filtered out by `state`/`team`; malformed → 400), reads its single route,
  and ignores `limit`/`nextToken`.

### 9.2 Auth

- `X-API-Key` → team (SHA-256 lookup, cached 30 s). A cache fill stamps the
  key's `last_used_at` in the background, at most once per minute per key
  (one in flight per driver; the `UPDATE` skips rows stamped less than a
  minute ago).
- `Authorization: Bearer <JWT>` (+ `X-Team-ID`) → user (+ team membership).
- `X-Admin-Token` == `--admin-token` → admin (`/nodes*`, `/admin/*`,
  including the dashboard API of §9.1).
- `X-Access-Token` == the sandbox's envd access token (vmon extension,
  `docs/src/reference/e2b-compat.md` §5) → that sandbox's team, only on
  `GET /sandboxes/{id}`, `POST /sandboxes/{id}/timeout` and
  `POST /sandboxes/{id}/refreshes` of that same sandbox (matched route +
  path ID; constant-time compare before any lookup; killed/unknown → 401).
  Other credentials take precedence; bearer/admin-only guards reject it.
- CLI login: `GET /docs/api/cli` (any Host that does not address a sandbox)
  serves a login form (email +
  password); success redirects to the CLI callback with `accessToken`
  (JWT, 1 h), `refreshToken`, `tokenEndpoint`, `revokeEndpoint`,
  `clientId`, `email`. `POST /auth/token` (refresh_token grant),
  `POST /auth/revoke`.

### 9.3 Placement

Candidates: gossip members with `roles.node`, `Alive`, not draining/unhealthy,
matching required features (egress features, volume locality), `arch`
matching the build artifact when a snapshot must be reused, and `backend` +
`cpu_baseline` when a running guest's memory must restore (migration;
`PlacementRequest` fields, empty = any). Score: free
vCPU/memory headroom against the node's advertised capacity (not the
overcommitted admission ceilings), +bonus when the node already has the
build's artifacts (`art/<build>/*` in KV), scaled by its scarcer headroom so
a full holder spills over to idle peers, −inflight creates.
Power-of-two-choices among the top candidates; on `busy`/failure retry the
next (max 3).

macOS guests (`PlacementRequest.guest_os`, from the build) need a node with
macOS slots (`sandbox_no_compatible_node` otherwise) and one of them free
(`sandbox_capacity_unavailable` otherwise) by the use the node publishes the
moment it changes. The node decides in the end: it answers `busy`, and the
driver tries another. Builds on a macOS template and prefetches of macOS
builds pick only such nodes.

Large builds (`scheduler::LARGE_FETCH_BYTES`, 8 GiB): a create never waits
on a large copy while a holder can take the sandbox. Holders are the alive
`art/<build>/*` records plus nodes listing the build in their gossiped
`cached_builds` (copies prefetched since the last record).
`PlacementRequest.fetch` (`FetchCost`) gives the bytes a node lacking the
build copies: the build's `ArtifactInfo.bytes`, or `bytes − base_bytes` on
nodes holding its overlay base (`base_build_id`: a recorded or gossiped
holder of that build, or of any overlay over it, found through the
`artbase/<base>/<node>/<build>` keys written beside `art/` for overlay
builds and dropped with them by artifact GC). When at least one holder
passes every filter, nodes that would copy more than 8 GiB are dropped;
when none does, they stay eligible and copy during the create. Smaller
builds, migration, and paused-sandbox resume apply no size rule.

Prefetch: when a build larger than 8 GiB becomes ready (supervisor, snapshot
finish) and on every create of one, the driver asks the
`scheduler::prefetch_targets` nodes — ready, non-draining node members of
the build's arch that hold no copy, would copy more than 8 GiB, and
advertise `disk_free_mb` ≥ the copy + 4 GiB — to `POST
/node/v1/artifacts/{id}/prefetch` with the holders' cluster URLs as
sources. Each driver asks a node at most once per build per 10 min
(`Scheduler::claim_prefetch`); the requests run on a spawned task, outcomes
are logged, and 404 (nodes predating prefetch) is ignored. A prefetched node
shows in `cached_builds` and becomes a recorded holder after its first
create.

GPUs (`PlacementRequest.gpus`, the sandbox's effective count): a node is
compatible only with at least that many assignable GPUs in
`NodeCapacity.gpus` (empty `problem`; else `NoCompatibleNode` →
`sandbox_no_compatible_node`) and has room only while its free ones
(`GpuInfo::available`: no holder, no problem) minus this driver's in-flight
GPU creates on it (`NodeCounters.inflight_gpus`, held by the
`InflightGuard`) cover the request (else `NoCapacity` →
`sandbox_capacity_unavailable`). GPU requests get no snapshot bonus (they
cold-boot). The node reserves GPUs atomically at create/resume and answers
`busy` when another driver won the race, so the next candidate is tried.
The effective count is `metadata["vmon.gpus"]`, else the build artifact's
env `VMON_GPUS`, else 0 (decimal `0..=8`, else 400;
`limits::requested_gpus`), stored as `SandboxRow.gpus` and sent as
`CreateSandbox.gpus` / `ResumeSandbox.gpus`.

### 9.4 Sandbox lifecycle (driver-side state machine)

```mermaid
stateDiagram-v2
  [*] --> Running: create (txn admit + route)
  Running --> Pausing: pause / timeout+autoPause
  Pausing --> Paused: node snapshot ok (route deleted, store state=paused)
  Paused --> Resuming: connect / resume / ingress autoResume
  Resuming --> Running
  Running --> [*]: kill / timeout (route deleted, node kill, store state=killed)
  Paused --> [*]: kill (node kill, store state=killed)
  Running --> Snapshotting: snapshots / fork
  Snapshotting --> Running
  Running --> Migrating: admin migrate / evacuator (draining node)
  Migrating --> Running: target resumed (route + node_id moved) or rolled back to the source
  Migrating --> Paused: rollback resume failed (stays paused on the source)
  Paused --> Paused: migrate node-local pause (node_id moved)
```

**Migration** (`lifecycle::migrate`, offline, snapshot-based; `POST
/admin/sandboxes/{id}/migrate` with optional `{"nodeID"}`, and the
evacuator): under the sandbox lock the target is the requested node or a
placed one — excluding the source, with the source's `arch`, `backend`, and
`cpu_baseline`, the egress features, the node-local volume pin (a volume
pinned to the source makes it unplaceable), and the route's vCPUs/memory;
the build's holders give the artifact bonus. The route goes `migrating`
(still the source), `paused/<id>/owner` is deleted (a restarted source must
not publish), the source pauses with `PauseSandbox{memory, handover}`
(node-local, no upload), the target `POST /sandboxes/{id}/adopt`s it
(`SandboxMeta` with the route's `endAt` and the envd token, `source`,
build holders as `artifact_sources`: §8.5) and resumes it with the same
deadline. One KV transaction guarded by the lock value
(`SandboxLock::fence`) then writes the route `running` on the target and
the row's `node_id` (state still `running`; same execution, no event);
deadline changes all take the lock, so the route's `endAt` cannot move
meanwhile. Only then does the source `DELETE /sandboxes/{id}/paused` (a
failure is logged; the reconciler kills the stale copy). A failed adopt or
resume drops the target's copy and resumes the source from its handover
pause (route back to `running`); if that fails too the sandbox stays paused
on the source (row paused, route removed, `paused` event). A paused row
whose alive holder has no published `paused/<id>/remote` (published → 409)
moves the same way without a resume: adopt, then one fenced txn sets
`node_id` and deletes `paused/<id>/owner`, then the old holder drops its
copy. Same ID, guest processes, and memory survive; ingress waits on
`migrating` like `resuming`, in-flight connections (GC4 tunnels on the
source) drop. An unlocked `migrating` route (its driver died) is never
killed as abandoned: the reaper and the reconciler first ask its node —
running → route `running`; paused → resumed there (else left paused);
`not_found` → orphan-killed; unreachable → retried — and the target's
stray copy is killed by the listed-VM pass.

**GPU sandboxes** (`SandboxRow.gpus > 0`) cannot snapshot memory (the VMM
refuses `--vfio-gpu` with restore/fork; the node answers
`gpu_memory_snapshot` to a memory pause or snapshot, which the driver never
sends). `limits::captures_memory` turns every pause (API, reaper
`autoPause`, the reconciler's re-pause) and every snapshot (named, fork)
into a filesystem-only one, leaving the stored `autoPauseMemory` /
`autoResume` flags as requested. Creates and resumes set `cold_boot` and
carry `gpus`; a resume boots the paused disk on its holder (or, with a
published generation, on a node placed with the GPU filter) and
re-reserves GPUs there — 503 `sandbox_capacity_unavailable` while they are
held. Fork children cold-boot from the filesystem-only fork build on the
source's node with the source's GPU count. Migration refuses GPU sandboxes
(400), so the evacuator leaves them on a draining node.

Resume of a paused sandbox prefers its holder while it is alive (the
holder still gets `paused/<id>/remote`, in case it lost its local copy).
Otherwise, when the record exists, `Scheduler::place_paused` picks an
`object-store` node with the record's `arch`, preferring matching `backend`
+ `cpu_baseline` (memory restore) and falling back to a rootfs-only cold
boot (guest processes lost, disk kept) on a same-arch node; volumes on
node-local storage still pin. The route and `node_id` move to the new node
and `paused/<id>/owner` follows. Without a record an unavailable holder
fails as before. Kill writes the `paused/<id>/deleted` fence before
contacting the holder, then deletes the generation's objects and record
(a cleanup failure fails the kill, keeping the record for the retry) and
the owner key; retention-driven kills use the same path.

Transitions take `lock/sbx/<id>` (TTL 60 s), except a kill of a running
sandbox no transition holds: it deletes route + admission index in one
compare-and-delete (`lock/sbx/<id>` missing, route `mod_rev` unchanged) — no
other transition can start without the route — then kills on the node and
marks the row killed; otherwise it waits for the lock. Lifecycle operations
run to completion in their own task even when the API client disconnects,
so a client timeout never strands an admission slot, a transitional route,
or a hidden fork template. The raft-leader driver runs:
the **reaper** (every 1 s: routes past `endAtMs` → pause or kill; an automatic
pause its node is too busy for or does not answer is tried again, one it
refuses becomes a kill; a route still in a transitional state with its lock
free was abandoned by a dead driver → kill, except `migrating`, which is
recovered first, and `pausing` whose node completed the pause, which is
recorded), the
**evacuator** (every 5 s: on alive nodes that are draining — admin status
or gossip flag — migrates unlocked running routes with more than 60 s
left and, on nodes without the `object-store` feature, node-local paused
sandboxes; at most 2 concurrent migrations per node, 60 s in-memory backoff
per sandbox after a failure), the
**reconciler** (every 10 s, in its own task so a pass stalled on the store never
delays the reaper; a sandbox whose repair fails is logged and retried next
pass: compare node `GET /sandboxes` with KV routes; routes
of `Dead` nodes, and of `Left` nodes that have not rejoined within 60 s — a
gracefully restarted node keeps its VMMs and adopts them — → store `killed` +
events; an unlocked running route older than 2 min whose VM its alive node
does not list counts as lost too (younger ones may still be booting even if
their create lock lapsed); running rows without a route, unlocked and
started over 2 min ago, are marked killed; VMMs a node reports without a route on that node are killed, except
a running VM whose row is paused on that node — a resume whose reply was
lost — which is paused again, and a paused VM whose route still names that
node: an interrupted migration's source pause, or a pause the node completed
after its driver gave up or died (unlocked `running` or `pausing` route),
which is recorded as if the reply had arrived; an unlocked `migrating`
route on an alive node is recovered as in **Migration**; a failed resume call itself first asks the
node whether the sandbox runs and then keeps it), and
**housekeeping** (every 60 s: snapshot builds stuck in `building` and fork
templates not retired for 30 min — their driver died — are failed/retired;
**artifact GC**: finished builds of deleted templates not referenced by a
route or paused sandbox (paused rows are read before and after the routes) →
node `DELETE /artifacts/{id}` on every holder (recorded holders and the
build's node); then fork templates whose builds are all collected are
hard-deleted). A fork retires its hidden template right after starting its
children, so a fork's build lives exactly as long as a running or paused
child uses it (children map its memory snapshot privately).

The **build supervisor** runs on every driver: each `building` build is
supervised by whichever driver holds `lock/build/<id>` (TTL 20 s, renewed
every 5 s by a task beside the polling, so slow polls cannot starve it), so
a dead driver's builds are adopted once its lease lapses; supervision stops
only when another driver holds the lease or the KV stays unreachable for a
whole TTL. The
holder polls the builder's `GET /node/v1/builds/{id}?logsOffset` every
500 ms, appends new lines to the build log (journal stream `blog/<build>`, draining all lines before
recording a terminal state), and on `ready` writes `art/<build>/<node>`,
the build's `artifact`, and its tags. A builder that is `Dead`/`Left` in
gossip (or lost the build) fails it. `started_at` is set when the builder
first reports `building` (a build waits in the node's `--max-builds` queue
as `waiting`); builds running longer than 1 h fail with
`build status polling timed out. Maximum build time is 1h0m0s.`

Build file contexts: `GET /templates/{id}/files/{hash}` returns a URL on
the driver's `public_url`, `PUT /templates/{id}/files/{hash}/upload?expires&signature`
(HMAC-signed, 30 min, no API auth), which sniffs gzip/tar and streams the body
to the alive node with the most free disk (`PUT /node/v1/files/…`), then
records `file/<templateID>/<hash>`. `StartBuild.file_sources` lists those
nodes. Builder choice: alive, non-draining nodes (gossip + admin status) of
the `fromTemplate` parent's arch, else the majority arch (ties → `x86_64`),
ordered by free memory/vCPU headroom minus running builds. For macOS
templates: nodes with a free macOS slot first, then holders of the parent;
a node that would copy the parent needs the disk for it (as in §9.3).

### 9.5 Ingress proxy

Resolves `(sandboxID, port)` → `sbx/<id>` route (local KV read) → owning node
→ `GET /node/v1/sandboxes/{id}/tunnel/{port}` upgrade → hyper HTTP/1.1 client
over the tunnel (WebSocket/Upgrade passthrough, streaming bodies, no
buffering). Implements: envd control paths (`/init`, `/freeze`, `/unfreeze`,
`/collapse`, `/fsfreeze`, `/fsthaw`, `/upgrade`) → 404 on port 49983;
`e2b-traffic-access-token` for non-49983 ports when
`allowPublicTraffic=false`; `maskRequestHost`; `httpsPorts` (TLS to guest,
no verify); auto-resume of paused sandboxes; holding a proxied response
whose upstream breaks while its sandbox is pausing/paused (`ingress::hold`:
no data, no error until the sandbox runs again, is killed, or 620 s pass), so
the SDKs' health probe after a failed stream does not auto-resume the
sandbox right after a pause; dial retry (5 × 100–400 ms);
502 bodies `The sandbox was not found` / `The sandbox is running but port is
not open`; CORS. A `migrating` route is waited out like `resuming` (up to
60 s, then the transitioning error) and holds broken responses; a
migration ends the source's GC4 tunnels, so in-flight connections drop and
new ones reach the target.

### 9.6 Volumes

With `--object-store`, a new volume is the prefix `volumes/<id>/` of the
operator store (`volumes.object_store`, no node): `volumeMounts` mount it as
a write-back S3 mount (§8.8) on any node with feature `object-store` (no
placement pin), the driver serves the volume-content API directly against S3
with the same object layout, and `DELETE /volumes/{id}` deletes the prefix.
Bring-your-own-bucket mounts (`vmonS3Mounts`, docs/src/reference/e2b-compat.md §5) are
validated at create (`lifecycle::s3mounts`), stored without credentials in
`sandboxes.s3_mounts` (inline credentials encrypted, `credentialsSecret`
re-resolved on every resume/fork), and forwarded to the node in
`CreateSandbox`/`ResumeSandbox`; fork children inherit them.

Otherwise a volume lives on one node (`volumes.node_id`) unless `--shared-volumes`
(all nodes see `--volumes-dir`). Sandboxes with `volumeMounts` are placed on
the owning node and get `--volume <tag>:<dir>`; the agent mounts virtio-fs
at the requested path. The volume-content API is proxied by the driver to
`/node/v1/volumes/{id}/content/...`.

### 9.7 CI runners (`driver::ci`)

GitHub Actions jobs with `runs-on: vmon…` run on one fresh sandbox each
(docs/src/operate/ci.md). A GitHub App (`db/ci_app`; created by the
dashboard's manifest flow or `PUT /admin/ci/app`) sends `workflow_job`,
`installation`, and `installation_repositories` webhooks to
`POST /ci/github/webhook` on the public listener, usually through a relay.
The app may be shared with other services: a relay forwards the CI events
either with GitHub's signature (vmon holds the app's webhook secret) or
re-signed with its own secret (vmon holds that); the stored "webhook
secret" is whichever signs what vmon receives.

- **Intake** (`ci::webhook`): HMAC-SHA256 of the raw body with the stored
  webhook secret (`X-Hub-Signature-256`, constant-time); missing/bad → 401,
  no app → 503, ping/foreign job/other events → 200, recorded → 202 (and
  the local controller is woken). Every 2xx-answered delivery GUID
  (`X-GitHub-Delivery`) is marked in `db/ci_delivery` for 25 h. App and
  installation permissions (`GET /app`, installations, installation
  webhooks) are stored; lacking Administration: write or Actions: read is a
  setup problem, never a refusal of `PUT /admin/ci/app`, and so is lacking
  Contents: read (tag pushes then keep branch cache scopes). Labels
  (`ci::labels`): exactly one `vmon[-size][/opt…]`
  label plus at most `self-hosted`/`linux`/`x64` (`vmon-macos`:
  `self-hosted`/`macos`/`arm64`); sizes `vmon-small` 2/4096,
  `vmon` 4/8192, `vmon-large` 8/16384, `vmon-xlarge` 16/32768, and the macOS
  guest `vmon-macos` 8192 MiB with all cores of its Mac (even, 4 to 32, within
  the team's limit) (vCPU/MiB); options `from=<template ref>` (default
  `--ci-template`, `ci`; `vmon-macos`: `--ci-macos-template`, `ci-macos`),
  `debug`.
  Other vmon labels refuse the job at intake. `Store::record_ci_job` applies
  the GitHub status (`queued` < `in_progress` < `completed`) only when it
  moves forward, so duplicates, recovered deliveries, and polls are no-ops.
- **Controller** (`ci::controller`, raft leader, 1 s tick + wake-ups): a
  queued job without a runner is decided — refused with a reason (unlinked
  or suspended account, missing/blocked team, size over the team's
  `max_vcpus`/`max_memory_mb`, public repository not allowed: policy
  `enabled && (anyone || actor ∈ users && triggering_actor ∈ users)`, actors
  from `GET /repos/{r}/actions/runs/{id}`) or given a runner record
  `vmon-<job>-<n>`. Provisioning runs under a claim (`claim_ci_runner`
  bumps `attempt`; every step commits only under it; claims older than
  25 min, three nodes at the create limit of 8 min each plus 1, are taken over): `lifecycle::create` with `CreateSpec.resources`
  = the label's size and `CreateSpec.guest_os` = its system (a template build
  of the other system fails the create with 400, which refuses the job before
  any sandbox exists; taken macOS slots are a 503, retried), no env vars,
  internet on, timeout 6 h 10 min capped by the team's `max_length_hours`,
  metadata `vmon.ci.job`/`vmon.ci.repo`/`vmon.ci.runner` (a claim first
  adopts a running sandbox of the runner's team whose `vmon.ci.runner` names
  the runner; creates through the API may not set `vmon.ci.*` keys) →
  repository JIT config (name, labels =
  the job's vmon label, group 1, work folder `_work`; a 409 name conflict
  deletes the stale registration and retries) → node
  `POST /sandboxes/{id}/processes`: `/bin/sh -c` exec of `./run.sh
  --jitconfig "$c"` as `user` in `/home/user/actions-runner`, the JIT config
  passed in an unset-before-exec env var (never persisted, never in argv of
  the logged command). The same command first writes the job gate
  (`ci::gate`) read-only to `/home/user/actions-runner/.vmon/job-started.sh`
  and exports `ACTIONS_RUNNER_HOOK_JOB_STARTED` to it. The worker runs it
  before the first step and waits for it; unless `GITHUB_REPOSITORY` is the
  runner's repository and, for a public repository, the account's policy at
  start time allows `GITHUB_ACTOR` and `GITHUB_TRIGGERING_ACTOR` (fail
  closed: unknown job → public, unknown account → public repositories off),
  it prints an `::error::` line and ends the VM synchronously (`sudo -n
  reboot -ff`, then sysrq `b`; a guest reboot is a VM exit), else SIGKILLs
  `Runner.Worker`/`Runner.Listener`/`run.sh`/`run-helper.sh` and sleeps
  forever (a hook that merely fails lets `always()` steps and action
  pre-scripts run). On `vmon-macos` the same command runs with no `user`
  (envd's default user, `$HOME` set) in `~/actions-runner`, writes the gate
  there, and always exports GitHub's `ACTIONS_RESULTS_URL` (the
  node's cache is unreachable from macOS guests). Its gate halts the guest
  (`sudo -n /sbin/halt -q`; a reboot does not end a macOS VM), then `pkill`s
  the wrapper scripts, listener and worker (with `-a`: they are the hook's
  ancestors) and sleeps forever; no command of it may fail the script, which
  the worker runs with `-e`. The VM exit reaches the driver as a lost sandbox
  (reconciler), whose runner then stops as `gone`. Team
  capacity (429), no node capacity (503), and
  GitHub rate limits/5xx retry every 15 s with the reason shown (job
  `waiting`); template/limit errors (400/403/404) refuse the job; other
  failures retry up to 3 times, then fail it.
- **Job ↔ runner**: GitHub hands a runner any queued job with its labels.
  `in_progress` binds the job to the runner it names; when that runner was
  provisioned for another job, that job inherits the started job's own
  runner (or gets a new one), so each waiting job keeps exactly one runner.
  A refused job that starts on a vmon runner is a steal: the job stays
  refused, the runner is stopped (`stolen`), and the job it was provisioned
  for is queued for a fresh runner. A job not decided yet (its `queued`
  webhook lost) is recorded from the `in_progress` report and adopted like a
  provisioned one (the gate already checked it).
  `completed` stops the runner; `debug` + `failure` holds it 30 min (job
  `held`, sandbox timeout extended), a job cancelled before it started
  releases its runner. Idle runners stop after 10 min, every runner 6 h after
  its sandbox started (a busy job is marked `failed`). A job that has
  had no sandbox for 24 h (`waiting_since`: since it was recorded or lost its
  last one, whichever runners it went through) fails, and so does a macOS job
  after three of its runners were removed as idle. Teardown: terminal stops (completed,
  hold over, 6 h, sandbox gone, stolen, provisioning failed) kill the
  sandbox first, then remove the GitHub registration (by id, or by name when
  the registration reply was lost; retried while GitHub fails, the app
  fails to load, or GitHub still reports the runner busy), then drop the
  record; a sandbox already gone counts as killed. Surplus and idle stops
  ask GitHub first and keep a runner GitHub reports busy (422; the revive
  commits only while the stop is still surplus/idle), and turn into
  `expired` at the 6 h cap; a stopping runner's stop only ever moves from
  surplus/idle to a terminal one.
- **Reconcile** (60 s): recover `workflow_job`/`installation*` deliveries
  vmon never handled, whether they failed or a relay answered GitHub
  without reaching vmon (`GET /app/hook/deliveries?per_page=100`, every
  outcome, following `Link: rel="next"` cursors until a page reaches past
  24 h or the last complete pass, ≤ 10 pages; newest attempt per GUID;
  older than 30 s; GUIDs in `db/ci_delivery` and untracked `workflow_job`
  actions skipped; the payload of `GET /app/hook/deliveries/{id}` goes
  through the intake handler; ≤ 3 fetches per GUID), poll unfinished jobs
  queued over 2 min ago (`GET …/actions/jobs/{id}`, 30 per pass, rotating
  through them; applied like a webhook), stop runners whose sandbox ended,
  kill sandboxes with `vmon.ci.runner` metadata no runner record owns (after
  2 min; also how a sandbox created by a claim that lost its claim ends,
  unless a newer claim adopted it), and delete offline `vmon-` GitHub
  runners without a record (10 repositories per pass, rotating; the record
  is re-read right before each delete).
- **GitHub client** (`ci::github`, `--ci-github-api`): app JWTs (RS256,
  9 min) for `/app…`, installation tokens cached per driver until 5 min
  before expiry.
- **Admin API** (`ci::api`): `/admin/ci…` (`X-Admin-Token`) and
  `/driver/v1/ci…` (cluster secret, plus `GET /app/webhook-secret` for the
  relay), same handlers: overview (app, accounts, setup problems, 7-day
  stats, newest 20 jobs), jobs (filters, `nextToken`/`X-Next-Token` = last
  job id), job (+ `events` from `ci/job/<id>`), job logs (409
  `not_available` until completed or held), repos, app (get/put/delete,
  manifest, conversions), account sync/link/unlink/public. `vmon admin ci`
  is its CLI.
- **Actions cache** (`node::ci_cache`; GitHub cache service v2 on the
  operator's disks, nothing stored at GitHub). The `ci` template renames
  `Runner.Worker.dll`'s one UTF-16 `ACTIONS_RESULTS_URL` literal to
  `ACTIONS_RESULTS_ORL` (sha256-pinned), so node/container actions get
  GitHub's results URL under that name and inherit the runner process's
  `ACTIONS_RESULTS_URL`; the start command sets it to
  `http://<guest default gateway>:7948/` after probing `GET /_vmon/ping`
  (else GitHub's `https://results-receiver.actions.githubusercontent.com/`),
  and exports `VMON_CACHE_URL=http://<gateway>:7948` (unset when the probe
  fails). The node's egress proxy hands guest connections to port 7948 of
  the host address (`+1`) of any lease in `--net-pool` — not only the TAP's
  own, so a sandbox migrated from another node (drain, evacuation) keeps
  reaching the cache at the gateway URL its runner exported — to the cache
  service with the sandbox id of the TAP the connection arrived on (no
  iptables change: TAP TCP is already redirected; nothing the guest sends
  identifies it). A
  sandbox without `db/ci_cache_grant/<id>` gets Twirp 403
  `permission_denied`. The controller writes each runner sandbox's grant
  every pass (the scope of the job GitHub reported on the runner, never of
  the job it was provisioned for) and resolves each runner's job's
  `CacheScope` into `CiJobRow.cache_scope` (`GET …/actions/runs/{id}`:
  event, head branch, head sha, pull
  requests; fork PRs through `GET …/pulls?head=`; repository id/default
  branch from the webhook or `GET /repos/{r}`): `pull_request*` writes
  `refs/pull/<n>/merge` and reads it, the base branch, then the default
  branch; `pull_request_target` writes the base branch; tag runs, i.e.
  `release` and a `push` whose head branch GitHub confirms is a tag peeling
  to the head sha (`GET …/git/ref/tags/{tag}`, then `GET …/git/tags/{sha}`
  per annotation; Contents: read; 404 or another sha: a branch push; a
  transient error retries), all write one per-repository `refs/tags/*` (no
  real ref contains `*`) and read it, then the default branch, so a release
  restores the newest entry any earlier tag saved and only tag runs read
  it; other events write `refs/heads/<head_branch>` and read
  it, then the default branch; an unknown ref writes an isolated
  `refs/vmon/runs/<run>`. Cache calls wait ≤ 20 s for the scope (then 503,
  which the toolkit retries). `CreateCacheEntry` reserves
  `(repo id, write ref, key, version)` (`Compare::Missing`; taken → 409
  `already_exists` like GitHub) and returns
  `http://<host ip>:7948/vmon/cache/<id>?sig=<token>`; the Azure SDK's Put
  Blob or Put Block/Put Block List land in `<data-dir>/ci-cache/` (blocks
  staged under `uploads/`, assembled in list order, hashed, fsync'd,
  renamed to `blobs/<sha256>`). `FinalizeCacheEntryUpload` checks the size
  and marks the entry ready (`entry_id` as a JSON string).
  `GetCacheEntryDownloadURL` searches the read refs in order: exact key,
  then each restore key as a prefix (newest entry first), version equal;
  hits update `last_used_at` (≤ once a minute). Signed tokens are random,
  per entry, held in node memory (upload 1 h, download 1 h) and bound to the
  sandbox. Downloads serve `Range`/`x-ms-range`; a node without the archive
  fetches it from a holder (`GET /node/v1/ci-cache/blobs/{sha256}`, cluster
  secret), streaming it to the guest while writing its own verified copy
  (ranged requests wait for the copy), then registers as a holder. Every
  other Twirp call (artifacts, …) is forwarded unchanged (headers incl.
  `Authorization`, body) to `--ci-results-upstream`, for granted sandboxes
  only. Eviction: the driver leader sweeps every 10 min (entries unused
  7 days, then each repository's least recently used entries beyond
  50 GiB); each node keeps its copies within `--ci-cache-mb` (default 10%
  of the data filesystem, at most a fifth of its free space plus the copies
  held at start; LRU by file mtime, pinned while read or written)
  and drops copies no entry uses every 10 min; evicting a blob's last copy
  deletes its entries. Admin: `GET /admin/ci/caches`,
  `GET|DELETE /admin/ci/caches/{owner}/{name}[?keyPrefix=]`,
  `vmon admin ci caches`. Linux TAP nodes only: without the service the
  probe fails and jobs use GitHub's results service (GitHub's own cache).
- **Bazel remote cache** (`node::ci_cache::bazel`): the same node service
  speaks Bazel's HTTP cache protocol, `GET|HEAD|PUT /bazel/{ac,cas}/<sha256>`
  (`--remote_cache=$VMON_CACHE_URL/bazel`), attributed and granted like the
  Actions cache (no grant → 403; the scope wait applies). Entries are
  namespaced by the grant's repository id and stored only on the node, with
  no KV index: `<data-dir>/ci-cache/bazel/<repo id>/{ac,cas}/<aa>/<sha256>`
  (temp file under `tmp/`, fsync, rename; served with `Content-Length`). CAS
  bodies must hash to their key (400). Writes (AC and CAS) need a grant
  scope `refs/heads/*` or `refs/tags/*`; pull request (and isolated) scopes
  read only, PUT → 403. A local `GET` miss asks every other alive node
  (`GET /node/v1/ci-cache/bazel/{repo}/{kind}/{sha256}`, cluster secret,
  2 s for the first 200) and stores the copy (CAS verified). LRU within
  `--ci-bazel-cache-mb` (default 5% of the data filesystem, at most a fifth
  of its free space plus the entries held at start), recency in memory,
  seeded from file mtimes at start; an entry over half the budget is refused
  (413). Readers keep their file open across an eviction. Eviction is per
  file, so an AC `GET`/`HEAD` (and the peer route) decodes the
  `ActionResult` (`ci_cache::reapi`, a minimal protobuf wire reader) and
  serves it only if every CAS entry it references is indexed with its size:
  output files, stdout/stderr, each output directory's `Tree` and the files
  of its root and children (empty digests count as present). A valid hit
  marks the result and then those entries used; a stale or undecodable
  result is deleted and answered as a miss (on `GET`, then looked up on the
  peers). A result copied from a peer is served as copied: the peer
  validated it, and its outputs follow through the CAS fallback.
- **Sizes**: `CreateSpec.resources` (driver-internal, not on the E2B API)
  overrides the build's vCPUs/memory (build rules: 1 or even ≤ 32 vCPUs,
  ≥ 128 MiB; team limits). A size other than the build's sets
  `CreateSandbox.cold_boot` (the template disk boots fresh and runs its start
  command); placement, admission, route, and record use the override, so
  pauses and resumes keep it.

## 10. Guest agent (`vmon-agent`)

- Installed at `/usr/bin/envd`. Runs as the distro's `envd` service under
  systemd/OpenRC (like upstream), or as PID 1 for unknown distros
  (`init=/usr/bin/envd`) and in the unpack initramfs (`rdinit`). As PID 1 it
  mounts `/proc /sys /dev /dev/pts /dev/shm /run` (`/tmp` stays on the rootfs so
  build steps' files persist), cgroup2 at
  `/sys/fs/cgroup`, brings up `lo`, and reaps orphans. Logs are
  `vmon-log:{json}` lines on `/dev/console`.
- GC4 control loop on the `vmon.gc4` virtio-console port (threads), including
  tunnel streams.
- envd server (tokio, hyper HTTP/1.1) on `0.0.0.0:49983`: Connect v1 JSON +
  proto for `process.Process` and `filesystem.Filesystem`, REST `/health`,
  `/init`, `/envs`, `/metrics`, `GET/POST /files`, `/files/compose`, and the
  pause hooks (`/freeze`, `/unfreeze`, `/fsfreeze`, `/fsthaw`, `/collapse`).
  Reported `envdVersion` is the highest upstream version whose full feature
  set is implemented: `vmon_agent::envd::ENVD_VERSION` = `0.6.6` (also the
  `X-Envd-Version` header on `/init`; live `/upgrade`, 0.6.12, is not
  implemented).
- `/init` extensions: `sandboxId`, `templateId` (→ `E2B_SANDBOX_ID`,
  `E2B_TEMPLATE_ID`, `/run/e2b/.E2B_*`); `volumeMounts[]` items may carry
  `tag` (virtio-fs) instead of upstream's `nfs_target`. There is no MMDS:
  once a token is set, `/init` must present it in `X-Access-Token` **or**
  arrive from a loopback peer whose socket is owned by uid 0 (the agent's
  GC4 tunnel), which is how the node rotates the token after a resume. A macOS
  guest can restart its agent, or itself, while the VM runs on, and the token
  lives only in the agent's memory. So a macOS agent starts closed: it answers
  only `/health` and `/init` until the node's `/init`, which must come through
  the tunnel. After every agent reconnect, and after adopting the guest, the
  node asks with the token (`GET /envs`) and sends `/init` again if the agent
  refuses; one that never restarted keeps the env vars it was given.
- Workload cgroups (`user`, `ptys`, `system`) are created under envd's own
  cgroup v2 node (envd moves itself into `<own>/envd`); without a writable
  cgroup v2 the freeze endpoints are no-ops. envd remounts cgroup v2 with
  `favordynmods` (Linux 6.0+): every spawn migrates the child into a workload
  cgroup, and without it the first migration after the guest idled waits for an
  RCU grace period (~20 ms on the first command after a restore).
- Compressed swap: at start the agent hot-adds a zram device sized to
  `MemTotal` (compressed store capped at half of it, lzo-rle) and swaps to it
  at priority 100, unless a zram swap is already on (agent restart, or a
  template's own zram). A memory peak past the sandbox size then compresses
  cold pages instead of OOM-killing the workload; the host commits nothing
  beyond the VM's RAM. Snapshots and forks carry the device as guest memory.
  Templates get it with the agent they are built with.

## 11. Platform matrix

| | Linux/KVM | macOS/HVF | Windows/WHP |
|---|---|---|---|
| node role | yes (x86_64, aarch64) | yes (aarch64 guests) | no (vmm only) |
| driver role | yes | yes | no |
| macOS guests (`vmon vmm --macos-guest`, §8.10) | — | up to two per Mac, on Virtualization.framework | — |
| networking | TAP + NAT + egress proxy | user-net + packet filter | — |
| CoW rootfs | block overlay + hard-linked base (any fs; overlay clones reflink on XFS/btrfs) | block overlay (clones via `fclonefileat`) | full copy (`--disk-overlay-of`) |
| GPU passthrough (`vmon vmm --vfio-gpu`) | x86_64: whole NVIDIA GPU on `vfio-pci` or SR-IOV vGPU VF, direct boot, cold boot only (no pause/snapshot/fork) | — | — |

## 12. Verification

- Unit tests per crate (gossip convergence/failure detection with in-process
  sockets, raft KV linearizability/TTL/txn with in-process clusters, store
  methods on a private one-voter cluster (`store::testing::TestStore`), envd
  protocol handlers on the host build of the agent).
- `tests/` (repo root): VMM-only integration tests (`VMON_E2E=1`).
- `e2e/`: official E2B SDK suites (Python + JS) against a live monolithic
  `vmon serve` (`just e2e`); the distributed topology is
  covered by `tests/cluster.rs` and the scripts in `e2e/cluster/`.
- `tests/cluster.rs` (`VMON_CLUSTER_E2E=1`, `just cluster-e2e`): 3 drivers + 2
  nodes; raft bootstrap, cross-driver ingress, leader and node failover,
  graceful node restart (docs/src/develop/cluster-verification.md).
