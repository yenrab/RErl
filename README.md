# RErl (Rust) — OTP-like Library Design (Swift Parity)

> **Goal:** A Rust library, **RErl** (pronounced “R-erl”), closely mirroring your Swift/SwErl OTP-like APIs and behaviors while guaranteeing that **user code can never crash the host application**.

---

## 1) Overview & Scope

- **API parity** with Swift: keep names, concepts, and call patterns as close as possible (e.g., `startLink`, `call`, `cast`, init, linking/monitoring, named registration).
- **Behavior parity**: single-threaded actor per process, message passing, state isolation, reply semantics, event fan-out, and safe data structures guarded by a process.
- **Safety foundation**: links/monitors, process registry, PIDs, terms (optional), explicit `DOWN` messages, panic containment.
- **Out of scope (v1)**: UI/UX, distributed clustering, persistence, supervision trees.

---

## 2) Requirements & Assumptions

- **Core Elements**: `GenServer`, `GenStateM` (state machine), `EventManager`, `SafeDict`.
- **Process Model**: one **mailbox** (Tokio task) per process; handlers run serially within the mailbox loop.
- **Message Types**: any `Send + 'static`; library envelopes for `call` (sync) and `cast` (async). Optional SwErl-style terms (`Atom`, `Tuple`, `BinaryBits`) behind a feature.
- **Registration**: name↔PID registry; uniqueness enforced; lookup by name or PID.
- **Links/Monitors**: link on `startLink`; monitors yield `DOWN` notifications.
- **Threading**: Tokio runtime (`mpsc` + `oneshot`); fairness via serialized handlers.
- **Error Isolation**: **always** wrap mailbox/handler boundaries in `std::panic::catch_unwind`; a process crash never aborts the application.
- **Mailbox Policy**: **unbounded (memory-limited)** by default; optional per-process `mailbox_max`. If bounded, senders **await** capacity (no drop-by-default).

---

## 3) Architecture & Rationale

### 3.1 Module Responsibilities & Public API (RErl)

- **`rerl::pid`**
  - Types: `Pid(u64)`.
  - Functions: `Pid::next()`, `Display`, `FromStr`.
  - Notes: PID is identity; names are lookup helpers.

- **`rerl::registry`**
  - Types: `NameOrPid`.
  - API: `register(name, pid)`, `unregister(name)`, `resolve(id) -> (Pid, Sender)`, `exists(name) -> bool`.
  - Behavior: emits `DOWN` to watchers; cleans entries on any `ExitReason`.

- **`rerl::process`**
  - Types: `ExitReason`, `ProcessOptions { mailbox_max: Option<usize> }`.
  - API (internal): spawn/link/monitor.
  - Guarantees: **always** traps panics at task boundary; links/monitors implemented here.

- **`rerl::genserver`**
  - Trait: **Swift-parity names** (`initializeData`, `handleCall`, `handleCast`, `terminateCleanup`) with snake_case aliases.
  - Public wrappers: `startLink`, `startLinkGlobally`, `call_name`, `call_pid`, `cast_name`, `cast_pid` (plus Rust-idiomatic aliases).
  - Guarantees: serialized execution; `call` timeout; self-call guard; `Result`-based errors; `DOWN` on crash.

- **`rerl::genstatem`**
  - Trait: **Swift-parity names** (`initialize`, `handleCall`, `handleCast`, `notify`, `unlinked`).
  - Public wrappers: `startLink`, `startLinkGlobally`, `call_name/pid`, `cast_name/pid`, `notify_name/pid`.
  - Features: explicit state names, **per-state timeouts**, transitions via `Transition`.

- **`rerl::event_manager`**
  - API: `start_link`, `subscribe`, `unsubscribe`, `notify`.
  - Behavior: fan-out to subscribers on EM’s own mailbox; isolate slow subscribers (do not block EM); same panic/mailbox policies.

- **`rerl::safe_structs`**
  - `SafeDict` actor with `Cmd`/`Reply` enums + convenience helpers; snapshot semantics for iteration.

- **`rerl::terms`** *(feature: `terms`)*
  - Types: `Atom`, `Tuple`, `BinaryBits`.
  - Purpose: ease ports from SwErl; conversions yield `RErlError::Type` on mismatch.

**Cross-cutting defaults**
- `call` timeout: **5,000 ms** (override per call).
- Mailbox: **unbounded by default**; bounded mode `await`s capacity (no loss).

---

## 4) Concurrency & Safety Choices

- **Always trap panics**: `catch_unwind(AssertUnwindSafe(async move { mailbox_loop().await }))` at the task boundary → `ExitReason::Panic` + `DOWN`, never abort the host.
- **Self-call guard**: detect `call(self, …)` and return `RErlError::SelfCall`; allow `cast(self, …)`.
- **Backpressure**: unbounded mailboxes minimize contention; bounded mode applies **await** backpressure to senders.
- **Cancellation**: dropping the caller’s `Future` cancels **waiting**, not server work.

---

## 5) Process Registry & Name Resolution

**Data Structures**

- `Registrar` holds:
  - `name_to_pid: DashMap<String, Pid>`
  - `pid_to_sender: DashMap<Pid, Sender>`
  - `pid_counter: AtomicU64`

**API**

- `Pid::next() -> Pid`
- `register(name: &str, pid: Pid) -> Result<(), RErlError>` (fails if taken)
- `unregister(name: &str)` (idempotent)
- `resolve(id: NameOrPid) -> Result<(Pid, Sender), RErlError>`
- `exists(name: &str) -> bool`

**Semantics**

- Register **after** successful initialize.
- On termination (Normal | Error | Panic), entries removed.
- Names are not identity; **PIDs are identity**.

**Performance**

- `DashMap` sharding for low contention; O(1) avg operations.

---

## 6) GenServer — Detailed API (Swift Parity)

### 6.1 Behavior Trait (Swift-style names with Rust aliases)

```rust
pub trait GenServerBehavior: Send + 'static {
  type State: Send + 'static;
  type Msg: Send + 'static;
  type Reply: Send + 'static;

  // Swift: initializeData(initialData: Any) -> State
  fn initializeData(initialData: Option<Box<dyn AnySend>>) -> Result<Self::State, String>;

  // Swift: handleCall(message: Any, state: inout State) -> Reply
  fn handleCall(state: &mut Self::State, message: Self::Msg) -> Result<Self::Reply, String>;

  // Swift: handleCast(message: Any, state: inout State)
  fn handleCast(state: &mut Self::State, message: Self::Msg) -> Result<(), String>;

  // Swift: terminateCleanup(reason: ExitReason)
  fn terminateCleanup(state: Option<&mut Self::State>, reason: ExitReason) { let _ = (state, reason); }

  // Rust aliases (default forwarders)
  #[allow(non_snake_case)]
  fn initialize_data(initial: Option<Box<dyn AnySend>>) -> Result<Self::State, String> { Self::initializeData(initial) }
  #[allow(non_snake_case)]
  fn handle_call(state: &mut Self::State, msg: Self::Msg) -> Result<Self::Reply, String> { Self::handleCall(state, msg) }
  #[allow(non_snake_case)]
  fn handle_cast(state: &mut Self::State, msg: Self::Msg) -> Result<(), String> { Self::handleCast(state, msg) }
  #[allow(non_snake_case)]
  fn terminate(state: Option<&mut Self::State>, reason: ExitReason) { Self::terminateCleanup(state, reason) }
}
### 6.2 Public API — Swift-parity wrappers (`rerl::genserver`)

The GenServer API mirrors Swift’s `GenServer.swift` while offering Rust aliases. It provides process start functions, synchronous `call` operations with timeouts, and asynchronous `cast` operations.

```rust
// Start links
pub async fn startLink<B: GenServerBehavior>(
  name: Option<&str>,
  server: std::marker::PhantomData<B>,
  initialData: Option<Box<dyn AnySend>>,
  opts: ProcessOptions
) -> Result<Pid, RErlError>;

pub async fn startLinkGlobally<B: GenServerBehavior>(
  name: &str,
  server: std::marker::PhantomData<B>,
  initialData: Option<Box<dyn AnySend>>,
  opts: ProcessOptions
) -> Result<Pid, RErlError>;

// Calls & casts (Swift has overloads for name/PID) — one-to-one wrappers
pub async fn call_name<B: GenServerBehavior>(
  name: &str,
  message: B::Msg,
  timeout: Duration
) -> Result<B::Reply, RErlError>;

pub async fn call_pid<B: GenServerBehavior>(
  pid: Pid,
  message: B::Msg,
  timeout: Duration
) -> Result<B::Reply, RErlError>;

pub fn cast_name<B: GenServerBehavior>(
  name: &str,
  message: B::Msg
) -> Result<(), RErlError>;

pub fn cast_pid<B: GenServerBehavior>(
  pid: Pid,
  message: B::Msg
) -> Result<(), RErlError>;

// Rust-idiomatic aliases exist: start_link, call(NameOrPid,..), cast(NameOrPid,..)

---

## 7) GenStateM — Detailed API (Swift Parity)

The GenStateM API matches Swift’s `GenStateM.swift`. It introduces explicit state names, per-state timeouts, and transition management.

\`\`\`rust
pub trait GenStateMBehavior: Send + 'static {
  type State: Send + 'static;
  type Event: Send + 'static;
  type Reply: Send + 'static;
  type StateName: Copy + Eq + Send + 'static;

  fn initialize(initialData: Option<Box<dyn AnySend>>)
      -> Result<(Self::StateName, Self::State, Option<Duration>), String>;

  fn handleCall(st: &mut Self::State, name: &mut Self::StateName, message: Self::Event)
      -> Result<(Self::Reply, Transition<Self::StateName>), String>;

  fn handleCast(st: &mut Self::State, name: &mut Self::StateName, message: Self::Event)
      -> Result<Transition<Self::StateName>, String>;

  fn notify(st: &mut Self::State, name: &mut Self::StateName, message: Self::Event)
      -> Result<Transition<Self::StateName>, String>;

  fn unlinked(st: &mut Self::State, name: &mut Self::StateName, message: ExitReason)
      -> Result<Transition<Self::StateName>, String>;

  fn terminate(state: Option<&mut Self::State>, reason: ExitReason) { let _ = (state, reason); }
}

pub enum Transition<SN> {
  Keep,
  Next { next: SN, timeout: Option<Duration> },
  Stop(ExitReason),
}
\`\`\`

**Public API — Swift-parity wrappers (`rerl::genstatem`):**

\`\`\`rust
pub async fn startLink<B: GenStateMBehavior>(
  name: Option<&str>,
  statem: std::marker::PhantomData<B>,
  initialData: Option<Box<dyn AnySend>>,
  opts: ProcessOptions
) -> Result<Pid, RErlError>;

pub async fn startLinkGlobally<B: GenStateMBehavior>(
  name: &str,
  statem: std::marker::PhantomData<B>,
  initialData: Option<Box<dyn AnySend>>,
  opts: ProcessOptions
) -> Result<Pid, RErlError>;

pub async fn call_name<B: GenStateMBehavior>(
  name: &str,
  message: B::Event,
  timeout: Duration
) -> Result<B::Reply, RErlError>;

pub async fn call_pid<B: GenStateMBehavior>(
  pid: Pid,
  message: B::Event,
  timeout: Duration
) -> Result<B::Reply, RErlError>;

pub fn cast_name<B: GenStateMBehavior>(
  name: &str,
  message: B::Event
) -> Result<(), RErlError>;

pub fn cast_pid<B: GenStateMBehavior>(
  pid: Pid,
  message: B::Event
) -> Result<(), RErlError>;

pub fn notify_name<B: GenStateMBehavior>(
  name: &str,
  message: B::Event
) -> Result<(), RErlError>;

pub fn notify_pid<B: GenStateMBehavior>(
  pid: Pid,
  message: B::Event
) -> Result<(), RErlError>;
\`\`\`

**Semantics:**

- Per-state timeouts: `initialize` can set initial timeout; new states reset/cancel timers.
- Timeouts enqueue a `Timeout` event in FIFO order.
- Errors: `Err(..)` → `RErlError::Handler`; panic → `ExitReason::Panic` + `DOWN`.
- Links/monitors: `unlinked` called on `DOWN`.
- Mailbox: unbounded by default; bounded mode awaits capacity.

---

## 8) SafeDict — Detailed API

The SafeDict provides a process-backed, serialized dictionary with convenient commands.

\`\`\`rust
pub mod safe_structs {
  pub mod safe_dict {
    use super::super::{Pid, RErlError, ExitReason};

    pub type Key<K> = K;
    pub type Val<V> = V;

    pub enum Cmd<K, V> {
      Get(Key<K>),
      Set(Key<K>, Val<V>),
      Remove(Key<K>),
      Exists(Key<K>),
      Len,
      Clear,
      Upsert(Key<K>, Val<V>, fn(&mut V)),
      CompareAndSet(Key<K>, fn(&V) -> bool, Val<V>),
      GetMany(Vec<Key<K>>),
      SetMany(Vec<(Key<K>, Val<V>)>),
      RemoveMany(Vec<Key<K>>),
      Keys,
      Values,
      Entries,
    }

    pub enum Reply<V> {
      None,
      Bool(bool),
      One(Option<V>),
      Many(Vec<V>),
      Entries(Vec<(String, V)>),
      Usize(usize),
    }
  }
}
\`\`\`

**Public API:**

- `start_link<K,V>(name, opts) -> Result<Pid, RErlError>`
- `call<K,V>(id, Cmd<K,V>, timeout) -> Result<Reply<V>, RErlError>`
- `cast<K,V>(id, Cmd<K,V>) -> Result<(), RErlError>`
- Convenience wrappers for `get/set/remove/exists/len/clear/...`

**Semantics:**

- Backed by `HashMap<K,V>`, operations serialized by process.
- `Upsert` mutates existing or inserts new; `CompareAndSet` only updates if predicate true.
- Iteration commands return snapshots to avoid holding locks.
- Mailbox: unbounded default; bounded awaits capacity.
- Errors: handler `Err(..)` → `RErlError::Handler`; panic → `ExitReason::Panic` + `DOWN`.

---

## 9) Error Model

### 9.1 `ExitReason` (process stop cause)

- `Normal` — clean stop.
- `Error(String)` — unrecoverable error chosen by behavior/driver.
- `Panic { payload: String }` — Rust panic caught by `catch_unwind`.

### 9.2 `RErlError` (API-level failures)

- `NotRegisteredByName(String)`
- `NotFound(Pid)`
- `MailboxFull` *(only when bounded)*
- `Timeout`
- `ProcessDown { pid: Pid, reason: ExitReason }`
- `ProcessPanic`
- `Handler(String)`
- `Registry(String)`
- `Type(String)`
- `SelfCall`

### 9.3 Flow Rules

- Handler `Err(e)` → `RErlError::Handler(e)` (process lives).
- Panic → `ExitReason::Panic` → `DOWN` to monitors; pending `call`s get `ProcessDown`.
- Resolve failures: `NotRegisteredByName`/`NotFound`.
- Bounded mailbox full: `MailboxFull`.
- **Self-call** (`call(self, ..)`) → `RErlError::SelfCall`.

### 9.4 Swift Mapping (informal)

| Swift/SwErl error      | RErl counterpart                      |
|------------------------|---------------------------------------|
| name not registered    | `NotRegisteredByName`                |
| pid not found          | `NotFound`                           |
| call timeout           | `Timeout`                            |
| handler threw          | `Handler(String)`                    |
| process crashed        | `ProcessDown{…, Panic}` + `DOWN`     |
| registry duplicate     | `Registry(String)`                   |
| bad term/type          | `Type(String)`                       |

---

## 10) `DOWN` Message Shape

\`\`\`rust
pub struct Down {
  pub pid: Pid,
  pub reason: ExitReason,
  pub monitor_ref: u64,
  pub when: std::time::SystemTime, // for logs/observability
}
\`\`\`

- `pid`: monitored process
- `reason`: why it exited
- `monitor_ref`: unique per `monitor()` call (disambiguates multiple monitors)
- `when`: emission timestamp (human-readable logs). Internally we may also record a monotonic `Instant` for ordering.

---

## 11) BEAM-compat Profile

**Goal:** Mirror BEAM where it matters, while **never** allowing user panics to abort the host process.

**Defaults**

- `call` timeout: **5000 ms** (override per call).
- `call` **monitors** the target; if it dies, return `RErlError::ProcessDown`.
- Replies & identity: use **PIDs** and unique **monitor_ref**; names are for lookup only.
- Mailboxes: **unbounded by default**; optional `mailbox_max`; bounded awaits capacity (no drops).
- Panic policy: **always** trap panics → `ExitReason::Panic` + `DOWN`.
- Self-call guard: `GenServer::call(self, ..)` → **`RErlError::SelfCall`**; `cast(self, ..)` allowed.
- Terminate hook: must be quick/non-blocking; avoid heavy I/O/awaits.
- `DOWN` shape: `Down { pid, reason, monitor_ref, when }`; internals may also record monotonic `Instant`.

**Guidance (BEAM-style)**

- Keep handlers short; avoid blocking; insert yield points for long work (spawn helpers).
- Prefer typed message enums; reserve `AnySend` for interop; return `Type(..)` on mismatch.
- For flow control, design protocols with acknowledgments/backpressure when producers can outpace consumers.

**Feature Flags**

- `down_lean`: optional lean `DOWN { pid, monitor_ref }`.
- `terms`: enable `Atom/Tuple/BinaryBits` interop.
- `tracing`: enable more detailed per-message spans (off by default).

**Acceptance Criteria**

- Default `call` timeout is **5000 ms**; overrideable.
- Each `call` registers a temporary monitor; `DOWN` returned promptly on target exit.
- Self-`call` errors synchronously; self-`cast` succeeds.
- Panic in any handler never aborts the application; process emits `DOWN` with `Panic`.
- Bounded mailbox mode awaits capacity without dropping messages by default.

---

## 12) Non-Functional Concerns

- **Performance**: unbounded default mailboxes reduce contention; when bounded, backpressure via awaiting.
- **Reliability**: always-on panic trapping; links/monitors; no supervisors in v1.
- **Security**: `Send + 'static` bounds; type-safe envelopes.
- **Observability**: optional tracing spans per PID; events for `init`, `terminate`, `down`; `DOWN` includes timestamp.

---

## 13) Dev Review Notes

- **Panic containment**: Place `catch_unwind(AssertUnwindSafe(...))` at the task boundary. Ensure `panic = "unwind"` in Cargo profiles.
- **Self-call detection**: Need access to current `Pid` in handler context; propose `tokio::task_local!` for this.
- **Mailbox defaults**: `mpsc::unbounded_channel()` for default; if `mailbox_max` is set, use `mpsc::channel(n)` and await capacity.
- **`DOWN.when`**: Expose `SystemTime` for logs; also capture a monotonic `Instant` internally.
- **Monitor refs**: Use AtomicU64 to ensure uniqueness.
- **Terminate hooks**: Risk of blocking; consider a short watchdog (e.g., 100ms) before force cleanup.
- **Registry API**: Define sender type alias for clarity, bounded/unbounded based on `ProcessOptions.mailbox_max`.
- **Docs**: Clarify that dropping a `call` future cancels the wait, not the server work.

---

## 14) Decision Log

- **2025-09-20 • Proposal:** Anna proposes Tokio-based baseline • *Approved* • Impact: ecosystem lock-in
- **2025-09-20 • Proposal:** Noah proposes async-std alternative • *Rejected* • Impact: superseded by Tokio
- **2025-09-20 • Update (User):** Rename library Ruel → RuErl • *Superseded* • Impact: replaced by RErl
- **2025-09-20 • Update (User):** Require try-catch-like boundaries • *Approved* • Impact: all loops wrapped in `catch_unwind`
- **2025-09-20 • Update (User):** Rename library RuErl → RErl • *Approved* • Impact: crate/docs update
- **2025-09-20 • Requirement (User):** Handlers use `Result` style • *Approved* • Impact: clearer recoverable errors
- **2025-09-20 • Requirement (User):** Always trap panics (SwErl parity) • *Approved* • Impact: mandatory boundaries
- **2025-09-20 • Requirement (User):** Growable mailboxes default; overrideable max • *Approved* • Impact: unbounded channel, optional `mailbox_max`
- **2025-09-20 • Requirement (User):** `DOWN` messages include `pid`, `reason`, `monitor_ref`, `when` • *Approved* • Impact: richer observability
- **2025-09-20 • Addition (User):** Add `RErlError::SelfCall` and enforce self-call guard • *Approved* • Impact: prevents deadlocks by design
- **2025-09-20 • Addition (Anna):** Add BEAM-compat Profile section • *Approved* • Impact: shared defaults/checklist for dev handoff


## 15) Diagrams

### 15.1 GenStateM Flow

```mermaid

stateDiagram-v2
  [*] --> Init
  Init --> S: initialize -> (state, timeout)
  state S: a working state
  S --> S: cast/event -> Keep
  S --> S2: call/event -> Next{S2, t?}
  S --> [*]: Stop(reason)
  S --> S: Timeout -> Next{S, t?}

```

### 15.2 GenServer Call/Cast Sequence
```mermaid

sequenceDiagram
  participant C as Caller
  participant S as GenServer
  C->>S: call(msg, reply_chan)
  activate S
  S->>S: handleCall(msg, state)
  alt reply
    S-->>C: reply(value)
  else panic
    S-->>C: RErlError::ProcessDown
  end
  deactivate S
```

  ### 15.3 Registry Flow
```mermaid
sequenceDiagram
  participant Dev as Developer
  participant Reg as Registry
  participant Proc as Process
  Dev->>Reg: register(name, pid)
  Reg-->>Dev: ok
  Dev->>Reg: resolve(name)
  Reg-->>Dev: pid
  Proc->>Reg: exit(reason)
  Reg-->>AllWatchers: DOWN{pid, reason}
```

### 15.4 EventManager Notify/Broadcast Flow

```mermaid
sequenceDiagram
  participant C as Client
  participant EM as EventManager
  participant A as Subscriber A
  participant B as Subscriber B
  Note over EM: Subscriptions are registered beforehand
  C->>EM: notify(event)
  activate EM
  EM->>A: deliver(event)
  EM->>B: deliver(event)
  Note right of EM: Fan-out on EM's mailbox<br/>Slow subscribers should not block EM
  alt A or B panics
    Note over A,B: Panic is caught, EM remains alive
  end
  deactivate EM
  ```

### 15.5 System Components Overview

```mermaid
%% diagram: system-overview
flowchart LR
  subgraph ClientSpace[Client Space]
    C[Client Code]
  end

  subgraph RErlCore[RErl Core Library]
    R[Registry]
    GS[GenServer]
    SM[GenStateM]
    EM[EventManager]
    SD[SafeDict]
  end

  C -- register/resolve --> R
  C -- call/cast --> GS
  C -- call/cast --> SM
  C -- subscribe/notify --> EM
  C -- dict ops --> SD

  GS -. monitor/link .-> R
  SM -. monitor/link .-> R
  EM -. monitor/link .-> R
  SD -. monitor/link .-> R

  GS_note[/"always traps panics, mailbox per process"/]
  GS -.-> GS_note
  SM_note[/"explicit states, timeouts allowed"/]
  SM -.-> SM_note
  EM_note[/"fan-out to subscribers"/]
  EM -.-> EM_note
  SD_note[/"serialized data structure ops"/]
  SD -.-> SD_note
```


### 15.6 System Components Overview

```mermaid
%% diagram: system-overview
flowchart LR
  subgraph ClientSpace[Client Space]
    C["Client Code"]
  end

  subgraph RErlCore[RErl Core Library]
    R["Registry"]
    GS["GenServer<br/>(always traps panics,<br/>mailbox per process)"]
    SM["GenStateM<br/>(explicit states,<br/>timeouts allowed)"]
    EM["EventManager<br/>(fan-out to subscribers)"]
    SD["SafeDict<br/>(serialized data ops)"]
  end

  C -- register/resolve --> R
  C -- call/cast --> GS
  C -- call/cast --> SM
  C -- subscribe/notify --> EM
  C -- dict ops --> SD

  GS -. monitor/link .-> R
  SM -. monitor/link .-> R
  EM -. monitor/link .-> R
  SD -. monitor/link .-> R
  ```
  ### 15.3 Links/Monitors & DOWN Propagation

```mermaid
%% diagram: links-monitors-down
sequenceDiagram
  participant W1 as Watcher 1
  participant W2 as Watcher 2
  participant P as Process

  Note over W1,P: Two watchers monitoring the same process

  W1->>P: monitor(pid)
  W2->>P: monitor(pid)

  rect rgba(255,200,200,0.15)
    Note over P: Process crashes (panic)
    P-->>W1: DOWN { pid, reason:Panic,<br/>monitor_ref, when }
    P-->>W2: DOWN { pid, reason:Panic,<br/>monitor_ref, when }
  end
  ```

  ### 15.7 Process Lifecycle with Panic Containment

```mermaid
%% diagram: process-lifecycle-panic
flowchart TD
  A["spawn process<br/>(Tokio task)"] --> B["enter mailbox loop"]
  B --> C{"receive message?"}
  C -- "no" --> B
  C -- "yes" --> D["dispatch handler<br/>(handleCall | handleCast | notify)"]

  %% Handler outcomes
  D --> E{"handler outcome"}
  E -- "Ok(..)" --> F["commit (state update if any)"]
  E -- "Err(e)" --> G["map to RErlError::Handler(e)<br/>(reply if call)"]
  E -- "panic!" --> P["catch_unwind at task boundary<br/>ExitReason::Panic"]

  %% Normal flow after Ok/Err
  F --> B
  G --> B

  %% Panic containment path
  P --> T1["invoke terminateCleanup(state, Panic)"]
  T1 --> U["unregister from Registry"]
  U --> M["broadcast DOWN{ pid, reason:Panic,<br/>monitor_ref, when }"]
  M --> X["stop task"]

  %% Other termination paths
  F2["explicit stop requested<br/>(Transition::Stop / normal exit)"] --> T2["terminateCleanup(state, Normal)"]
  T2 --> U2["unregister from Registry"]
  U2 --> M2["broadcast DOWN{ pid, reason:Normal,<br/>monitor_ref, when }"]
  M2 --> X

  %% Timeout path (for GenStateM state timeouts or call timeout handling)
  S["state timeout fires<br/>(internal Timeout message)"] --> B
  CT["call timeout at caller"] -->|no effect on server work| B

  %% Optional terminate watchdog
  T1 -. optional watchdog .-> W{"exceeds budget?"}
  W -- "yes" --> FZ["force tear-down"]
  W -- "no" --> U
  ```

  ### 15.8 SafeDict Request/Reply & Snapshot Iteration

```mermaid
%% diagram: safedict-request-reply
sequenceDiagram
  autonumber
  participant C as Client
  participant SD as SafeDict Process

  C->>SD: call(SetMany([(k1,v1),(k2,v2)]), reply_tx)
  activate SD
  SD->>SD: apply mutations (serialized)
  SD-->>C: reply(Reply::None)
  deactivate SD

  C->>SD: call(GetMany([k1,k2]), reply_tx)
  activate SD
  SD->>SD: read values (no external locks)
  SD-->>C: reply(Reply::Many([v1,v2]))
  deactivate SD

  C->>SD: call(Keys, reply_tx)
  activate SD
  SD->>SD: snapshot keys (copy)
  SD-->>C: reply(Reply::Entries([...]))
  deactivate SD

  C->>SD: cast(Clear)
  activate SD
  SD->>SD: clear map
  deactivate SD

  Note over C,SD: All ops serialized. Iteration replies are snapshots.
  Note over C,SD: Mailbox unbounded by default, bounded mode awaits capacity.
```

### 15.9 GenStateM State Timeout Path

```mermaid
%% diagram: genstatem-timeout-path
sequenceDiagram
  autonumber
  participant C as Client
  participant T as State Timer
  participant SM as GenStateM Process

  C->>SM: startLink(...initialData...)
  activate SM
  SM->>SM: initialize(...) -> (State=S1, timeout=2s)
  SM-->>C: Pid
  deactivate SM

  Note over T,SM: Arm timer for current state (S1, 2s)

  T-->>SM: Timeout (S1)
  activate SM
  SM->>SM: handle Timeout -> Transition::Next{ next=S2, timeout=3s }
  deactivate SM

  Note over T,SM: Cancel S1 timer, arm new timer for S2 (3s)

  C->>SM: call(eventX, reply_tx)
  activate SM
  SM->>SM: handleCall(eventX) -> (Reply, Keep)
  SM-->>C: reply(Reply)
  deactivate SM

  T-->>SM: Timeout (S2 after 3s)
  activate SM
  SM->>SM: handle Timeout -> Transition::Stop(Normal)
  deactivate SM
```