# Restate: A High-Level Overview (with a focus on the SQL query engine)

> Scope: a map of the system, not a deep dive. Every claim cites the file it comes from
> (paths are relative to the repo root). Where the in-repo docs and the code disagree, the code wins
> and the discrepancy is noted.

---

## 1. What Restate is

Restate runs durable building blocks for applications: durable AI agents, workflows-as-code,
microservice orchestration, event processing, async tasks and stateful actors (`README.md:17-26`).
Users write services with SDKs (TypeScript, Java/Kotlin, Python, Go, Rust — `README.md:35-41`). Restate
invokes those services, records each step in a durable journal, and keeps their state.

The server is a Rust workspace. Its main crates are listed in `Cargo.toml:46-90`.

---

## 2. Node roles

A single `restate-server` binary takes on one or more **roles** (`crates/types/src/nodes_config.rs:133-147`):

| Role | Purpose (doc comment) | Started in |
|---|---|---|
| `HttpIngress` | "Serves HTTP ingress requests" (`nodes_config.rs:135`) | `crates/node/src/lib.rs:405` |
| `Admin` | "Admin runs cluster controller and user-facing admin APIs" (`nodes_config.rs:137`) | `crates/node/src/lib.rs:423` |
| `Worker` | "A worker runs partition processor (journal, state, and drives invocations)" (`nodes_config.rs:139`) | `crates/node/src/lib.rs:369` |
| `LogServer` | "Serves a log-server for replicated loglets" (`nodes_config.rs:141`) | `crates/node/src/lib.rs:329` |
| `MetadataServer` | "Serves the metadata store" (`nodes_config.rs:146`) | `crates/node/src/lib.rs:265` |

A single-node setup runs all roles in one process. A cluster spreads them across nodes.

```mermaid
flowchart LR
    subgraph Clients
        APP[App / HTTP client]
        KAFKA[Kafka topics]
        CLI[restate CLI / Web UI / restatectl]
    end

    subgraph Node["restate-server node (roles enabled per node)"]
        ING[HttpIngress<br/>crates/ingress-http]
        KIN[Kafka ingress<br/>crates/ingress-kafka]
        ADM[Admin<br/>crates/admin<br/>REST API, cluster controller,<br/>/query endpoint]
        WRK[Worker<br/>crates/worker<br/>partition processors + invoker]
        LS[LogServer<br/>crates/log-server]
        MS[MetadataServer<br/>crates/metadata-server]
    end

    SVC[User services<br/>SDK deployments]

    APP --> ING
    KAFKA --> KIN
    CLI --> ADM
    ING -- IngestionClient --> WRK
    KIN -- IngestionClient --> WRK
    WRK -- Bifrost appends/reads --> LS
    WRK -- invoke --> SVC
    ADM -. metadata .-> MS
    WRK -. metadata .-> MS
    ADM -- SQL scans / tasks --> WRK
```

---

## 3. The core data path: log → partition processor → partition store

### 3.1 Partitions and the log (Bifrost)

- Work is split into **partitions** by **partition key** (`crates/partition-store/README.md:5-12`).
- Each partition has a log. **Bifrost** (`crates/bifrost`) is Restate's log abstraction. Log addresses are
  `LogId` (`crates/types/src/logs/mod.rs:52`) and `Lsn` (`crates/types/src/logs/mod.rs:103`).
- Bifrost writes through pluggable **loglet providers** (`crates/types/src/logs/metadata.rs:680-690`):
  - `Local`: a local RocksDB loglet.
  - `InMemory`: for testing.
  - `Replicated`: "restate's native log replication system", which needs the `log-server` role on
    enough nodes.

### 3.2 Partition processor (Worker role)

- Every `PartitionProcessor` (`crates/worker/src/partition/mod.rs:292`) reads its partition's log
  starting at its last applied LSN (`crates/worker/src/partition/mod.rs:596-606`). It applies each
  record to its state machine (`crates/worker/src/partition/state_machine/`).
- The **leader** of a partition appends its own records to Bifrost through the `SelfProposer`
  (`crates/worker/src/partition/leadership/self_proposer.rs:36`, uses `restate_bifrost::Bifrost` at line 13).
  It also runs the **invoker** (`restate_invoker_impl::Service`, `crates/worker/src/partition/leadership/mod.rs:36`),
  which calls user services.
- Ingress (HTTP and Kafka) submits records per partition key through `IngestionClient`
  (`crates/ingestion-client/src/lib.rs:15,23-31`; used in `crates/ingress-http/src/server.rs` and
  `crates/ingress-kafka/src/lib.rs`). Its sessions follow the partition leader and retry on `NotLeader`
  (`crates/ingestion-client/src/session.rs:186-190`).

### 3.3 Partition store

The partition store is "one partition's local state: a RocksDB column family holding everything the
partition processor applies from the log, such as invocation status, journals, user state, promises,
locks, timers, and the virtual queues with their entries" (`crates/partition-store/README.md:5-8`).
It also owns derived data: **secondary indexes and statistics** (`README.md:14-19`). V2 of the query
engine reads these (§5.3).

```mermaid
sequenceDiagram
    participant C as Client
    participant I as HttpIngress
    participant L as Leader PP (Worker)
    participant B as Bifrost (log / log-servers)
    participant F as All replicas' PPs
    participant S as PartitionStore (RocksDB)
    participant U as User service (SDK)

    C->>I: HTTP request
    I->>L: IngestionClient.ingest(partition_key, record)
    L->>B: append (SelfProposer)
    B-->>F: read stream from last applied LSN
    F->>S: apply to state machine
    L->>U: invoker drives invocation
    U-->>L: journal entries / results
    L->>B: append effects
```

> Note: this sequence summarizes the cited code paths. It is not a complete protocol description.
> I did not trace how invoker effects travel back to the log beyond the `SelfProposer` and the
> fencing tokens in `crates/worker/src/partition/leadership/fencing.rs:11`.

---

## 4. Observability via SQL: the big picture

Restate exposes its internal state as SQL tables, built on **Apache DataFusion**
(`docs/dev/datafusion.md:7`). Consumers:

- `POST /query` on the admin API (`crates/admin/src/rest_api/query.rs:136-160`). It returns Arrow IPC
  stream (`application/vnd.apache.arrow.stream`) or JSON (`query.rs:147-149, 242-257`).
- `restate sql` (CLI) and the Web UI (`docs/dev/datafusion.md:9-10`).
- `restatectl sql` over cluster gRPC, which uses the `restate.cluster` schema (`docs/dev/datafusion.md:67-70`).
- The node itself: built-in clients such as `index-catalog` and `storage-accounting`
  (`docs/dev/datafusion.md:155-156`; `crates/admin/src/index_catalog.rs`, `crates/admin/src/storage_accounting.rs`).

### 4.1 Two engines: V1 and V2

**Every node builds both engines** (`crates/distributed-datafusion/README.md:24`; `crates/node/src/query.rs:36-43`).

| | **V1** | **V2** (experimental, distributed) |
|---|---|---|
| Crate | `crates/storage-query-datafusion` | `crates/distributed-datafusion` |
| Execution model | The coordinator runs all operators. Workers only scan RocksDB and post-filter (`docs/dev/datafusion.md:47`) | Owner-bound stages run on the nodes that own the data, through `datafusion-distributed` over Restate RPC (`crates/distributed-datafusion/README.md:3-8`; `distributed/mod.rs:11`) |
| Network service | `RemoteQueryScannerServer`, task `datafusion-scan-server` (`crates/node/src/query.rs:257,265`) | `DistributedQueryServer`, task `distributed-query-server` (`query.rs:258,270`; `distributed/worker.rs:74-77`) |
| Indexes | None. The docs say there are no secondary indices (`docs/dev/datafusion.md:465`) | Can read a complete index instead of scanning (`crates/distributed-datafusion/README.md:10-15`; `access.rs:14-67`) |
| Requirement | — | Network protocol V7+ on every participating node (`README.md:17-22`) |

Both engines share one DataFusion runtime and memory pool (`crates/node/src/query.rs:64-68`) and one
`/query` rate limit (`query.rs:221`). They share the API crate `restate-storage-query-api`
(`crates/distributed-datafusion/README.md:3-5`).

**How a request picks an engine:**

1. The `X-Restate-Query-Engine: v1|v2` request header (`crates/admin/src/rest_api/query.rs:142, 190-191`),
   or `restate sql --engine v2` (`crates/distributed-datafusion/README.md:25`).
2. Otherwise the node default. That is V1 (`crates/storage-query-api/src/engine.rs:114-118`), unless
   `experimental-enable-query-engine-v2-default` is on (`crates/node/src/query.rs:234-251`).
3. The response echoes the chosen engine and adds `Server-Timing` with the planning time
   (`query.rs:153-154, 207-210, 237-240`).

```mermaid
flowchart TD
    REQ["POST /query<br/>(admin/src/rest_api/query.rs:161)"] --> SEL{"X-Restate-Query-Engine?<br/>query.rs:190"}
    SEL -- v1 / default --> V1["V1: storage-query-datafusion<br/>RestateQuerySession"]
    SEL -- v2 / v2-default --> V2["V2: distributed-datafusion<br/>RestateQuerySession"]
    V1 --> OUT["Arrow IPC or JSON stream<br/>+ X-Restate-Query-Session-Id<br/>+ Server-Timing"]
    V2 --> OUT
```

### 4.2 Shared contract: `restate-storage-query-api`

Its crate docs (`crates/storage-query-api/src/lib.rs:11-23`) describe four layers:

- `schema`: logical tables, their columns, native value types, SQL view and sharding.
- `selection`: typed conditions on columns that state which rows a read must return. Derived from SQL predicates.
- `scan`: the physical side, meaning storage records and prepared read requests run on a query IO worker.
- `tables`: declarations of the SQL catalog's tables.

Engine-facing types in `crates/storage-query-api/src/engine.rs`: `SessionOptions` (27), `QueryEngineVersion` (114),
`QueryEngine` (152, `create_session` at 208), `QuerySession` trait (228, `execute` at 237), `QueryResult` (246).

### 4.3 Wiring at node startup

`crates/node/src/query.rs`:

```
QueryEngineBuilder::new            (query.rs:46)   build V1 env + RemoteScannerManager
                                                  build V2 env (shares V1 runtime) + SourceRegistry
register_local_scanners            (query.rs:84)   each role registers what it can scan locally
                                                  (partition scanners on workers, loglet_workers on
                                                   log-servers, config / bifrost_read_streams per node)
create_services                    (query.rs:182)  RemoteQueryScannerServer + DistributedQueryServer
build_admin_engine (Admin only)    (query.rs:197)  register ClusterTables + UserTables in both envs,
                                                  pick the default version
```

---

## 5. The query engines in more detail

### 5.1 Tables

Tables live in three SQL namespaces: `restate.public` for user-facing `/query`, and `restate.cluster` for
operator queries (`docs/dev/datafusion.md:65-70`). By kind (`docs/dev/datafusion.md:238-270`):

- **Partitioned** (stored per partition and scanned per partition): `sys_invocation_status`, `sys_invocation_state`,
  `sys_scheduler`, `sys_user_limits`, `sys_locks`, `state`, `sys_journal`, `sys_journal_events`, `sys_inbox`,
  `sys_promise`, `sys_vqueue_meta`, `sys_vqueue_entry_status`, `sys_vqueues`.
- **Cluster metadata**: `sys_deployment`, `sys_service`, `sys_rules`, `nodes`, `partitions`,
  `partition_replica_set`, `partition_state`, `logs`.
- **Node fan-out** (each node contributes its own rows): `loglet_workers`, `bifrost_read_streams`, `config`.
- **Views**: `sys_invocation` (status + state), `logs_tail_segments`.

> ⚠️ Completeness: that list comes from the dev doc and **is likely incomplete**. The V2 catalog also
> registers statistics tables (`SysVirtualObjectStatsTable`, `SysServiceStatsTable`, `SysDeploymentStatsTable`,
> `SysScopeStatsTable` in `crates/distributed-datafusion/src/catalog/user_tables.rs:177-200`). Its cluster
> catalog registers `RegistryTable`, `MigrationJobsTable` and `PartitionFeaturesTable`
> (`catalog/cluster_tables.rs:127-139`). I did not resolve their SQL names. `sys_vqueues` is a V2 view
> for the Web UI (`user_tables.rs:206-209`).

### 5.2 V1: central planning, distributed scanning

The dev doc's own diagram (`docs/dev/datafusion.md:20-45`), condensed:

```
┌──────────────────────────── Admin node (coordinator) ─────────────────────────────┐
│  RestateQuerySession (context.rs:71)                                               │
│   SQL parse (PostgreSQL dialect) → logical plan → physical plan → execute_stream   │
│   joins / aggregates / sorts ALL run here                                          │
│                                                                                    │
│  PartitionedTableProvider (table_providers.rs:110)                                 │
│   ├─ partition pruning: FirstMatchingPartitionKeyExtractor (filter.rs:45)          │
│   │    keys from partition_key / target_service_key / id                           │
│   ├─ physical→logical partitions (table_providers.rs:156)                          │
│   └─ RemotePartitionsScanner → PartitionLocator (remote_query_scanner_manager.rs)  │
│          Local  ─────────────────┐            Remote{node_id} ──────────┐          │
└──────────────────────────────────┼──────────────────────────────────────┼──────────┘
                                   ▼                                      ▼
                   LocalPartitionsScanner                RPC: Open / Next(predicate) / Close
                   (partition_store_scanner.rs:207)      ScannerTask (scanner_task.rs:66)
                   ScanLocalPartition trait (:73)          - post-scan filter
                   RocksDB snapshot read on                - Arrow IPC encode
                   query IO threads                        - 60s inactivity expiry (scanner_task.rs:40)
```

Key behaviours:

- **Local vs remote** is decided per partition: `PartitionLocation::{Local, Remote{node_id}}`
  (`crates/storage-query-datafusion/src/remote_query_scanner_manager.rs:85-88`). If the partition's
  node is this node, the scan is local (`:118-124`).
- **Partition pruning**: predicates on `id`, `target_service_key` or `partition_key` limit which partitions
  are scanned. `IN` lists become multi-point reads (`docs/dev/datafusion.md:370-379`).
- **Dynamic filter pushdown**: for top-k queries, the tightening predicate is sent to remote scanners
  through `next_predicate` in each `Next` request (`docs/dev/datafusion.md:399-409`).
- **IO threads**: RocksDB iteration and deserialization run on `QueryIoExecutor` threads, not on tokio
  (`docs/dev/datafusion.md:411-419`).
- **Known bottlenecks**: decoding `sys_invocation_status`, no filtering before deserialization, no indexes,
  aggregations not pushed to workers, and one batch per round trip (`docs/dev/datafusion.md:423-493`).

> Doc/code drift: `datafusion.md:294` names `partition_filter.rs`. The extractor is actually in
> `crates/storage-query-datafusion/src/filter.rs:45`.

### 5.3 V2: distributed stages and index access

V2 addresses V1's two biggest limits. It ships **operators** to the data owners, not just scans, and it can
read **indexes**.

```mermaid
flowchart TB
    subgraph Coord["Coordinator (admin node)"]
        P["Plan with DataFusion<br/>+ DistributedPlanRule (runs last)<br/>distributed/mod.rs:67-73"]
        A["Access selection<br/>select_access (access.rs:1141)<br/>scan vs index, order, bound"]
        G["Global operators<br/>(final merge / sort / limit)"]
    end
    subgraph OwnerA["Owner node A — DistributedQueryServer"]
        TA["Owner-bound stage<br/>PartitionReadExec per partition<br/>(partition_reads.rs:55)"]
        PA["PP admits read between turns<br/>→ RocksDB snapshot capture<br/>(worker/.../query_reads.rs:11-16)"]
    end
    subgraph OwnerB["Owner node B — DistributedQueryServer"]
        TB["Owner-bound stage"]
        PB["PP capture"]
    end
    P --> A --> TA & TB
    TA --> PA
    TB --> PB
    TA -- "Arrow IPC, one batch per reply<br/>(distributed/ipc.rs)" --> G
    TB --> G
```

The pieces, from module docs:

- **Stage placement**: boundaries are installed after ordinary optimization, so stages express ownership
  (`distributed/mod.rs:131-133`). `plan_owner_task` ships a whole subtree to a single owner, so operators
  that combine several sources (for example a shard-local JOIN) run there (`distributed/mod.rs:176-180`).
- **Pushdown**: moves a bounded set of native operators into owner stages. Partition-local work can cross
  an owner union. Global requirements stay on the coordinator (`distributed/pushdown.rs`).
- **Shard-local joins**: an equi-join runs per shard when the declared sharding columns prove that
  matching rows share a shard (`distributed/shard_joins.rs`).
- **Join dynamic-filter relay**: a coordinator-side hash join forwards its key filter to the owner tasks
  that read the probe input (`distributed/relay.rs`).
- **Early emission filtering**: a partition read drops rows early only when the predicate is pure and
  cannot fail (`distributed/emission.rs`).
- **Partition capture**: before a read, the partition processor admits it "between two of its turns".
  It captures a storage snapshot plus any live state the read needs
  (`distributed/capture_metrics.rs`; `crates/worker/src/partition/query_reads.rs:11-16`).
- **Index access** (`access.rs:14-67`): a table lists the complete indexes that can replace a scan. The
  planner combines four inputs: the *declaration* (what storage holds), the *description* (what reading
  it would do for this query), the *capabilities* (what the reader can do) and the *policy*
  (`RuleBased` today, with rules G0–G7 at `access.rs:69-82`). Index reads require
  `experimental-enable-indexes` and must not be turned off by `admin.query-engine.disable-index-reads`
  (`access.rs:47-51`).
  Example from the docs (`access.rs:91-96`): `… WHERE effective_status = 'failed' ORDER BY created_at DESC LIMIT 50`
  reads `entry_by_status_created/1` (1 of 50 lanes) in order, with a bound of 50.
- **Known limit**: V2 doesn't bound batch bytes yet. A large-row query can exceed
  `networking.message-size-limit` (`crates/distributed-datafusion/README.md:33-34`).

### 5.4 Observing the query engine itself

The engine is instrumented too (`docs/dev/datafusion.md:108-214`):

- **Per query**: `QueryMetadata` holds the session ID, `query_ts`, collected headers, redacted SQL
  (literals replaced by `?`) and the planning duration. `QueryDiagnostics` adds a snapshot of
  row/batch counts, status and wall time. `plan_metrics()` returns native DataFusion `MetricsSet`s.
- **Correlation headers**: `x-restate-query-client`, `x-restate-query-origin` and the
  `x-restatecloud-*` headers are collected via `crates/admin/src/query_context.rs`.
  `x-restate-query-session-id` is returned in the response.
- **Logs**: "Executing query" and "Query finished" under the `query_engine` target.
- **Metrics**:
  - Query lifecycle: `restate_query_running`, `restate_query_running_max_age_seconds` and
    `restate_query_duration_seconds{status}`.
  - V2 tasks: `restate_query_tasks{state}`, `restate_query_tasks_reaped_total`,
    `restate_query_task_max_age_seconds`, `restate_query_task_max_busy_seconds` and
    `restate_query_task_requests`.
  - Snapshots: `restate_query_snapshots` and `restate_query_snapshot_max_age_seconds`. A long-held
    snapshot keeps RocksDB from compacting away old versions.
- **Plans**: `EXPLAIN VERBOSE` and `EXPLAIN ANALYZE VERBOSE` (`crates/distributed-datafusion/README.md:30-31`).
  For V2, ANALYZE shows each remote stage with the metrics its task reported (`distributed/analyze_view.rs`,
  `distributed/report.rs`).

---

## 6. Where to read next

| Topic | Start here |
|---|---|
| Query engine V1 walkthrough | `docs/dev/datafusion.md` |
| Query engine V2 overview | `crates/distributed-datafusion/README.md` |
| V2 index access rules | `crates/distributed-datafusion/src/access.rs` (module docs) |
| V2 distribution | `crates/distributed-datafusion/src/distributed/mod.rs` + submodule docs |
| Shared query API | `crates/storage-query-api/src/lib.rs`, `engine.rs` |
| Node wiring of both engines | `crates/node/src/query.rs` |
| `/query` HTTP endpoint | `crates/admin/src/rest_api/query.rs` |
| Partition store, indexes, statistics | `crates/partition-store/README.md` |
| Partition processor read admission | `crates/worker/src/partition/query_reads.rs` |

## 7. Gaps I did not verify (TODO)

- The cluster controller's responsibilities (`crates/admin/src/cluster_controller/`): not read.
- Metadata server internals and consensus (`crates/metadata-server`): not read.
- Replicated loglet / log-server protocol details (`crates/bifrost/src/providers/replicated_loglet`, `crates/log-server`): not read.
- SQL names of the stats, registry, migration-jobs and partition-features tables: only the Rust type names were confirmed.
