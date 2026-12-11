# cwld — the workload runtime

<!-- ccid:security:begin (rendered by ccid render; do not edit by hand) -->
**Security and dependencies:** watched by Renovate (with OSV vulnerability alerts); an update is merged only when its tests pass. See the [security policy](SECURITY.md).
<!-- ccid:security:end -->

`cwld` is the workload runtime of the VM/GPU system. It executes what the
conductor (`cdct`) decided: it runs a switch plan step by step, drives one
lifecycle state machine per instance, validates and applies class rules, runs
one-job CI workloads through the Forgejo dispatcher, and keeps enough state on
disk to report what a crash left behind. It never decides which instance
starts, who gets the card or whether memory is admitted.

The crate provides one binary, `cwld`, and one library, `cwld`.

## What it does

- **Classes as validated data.** The four classes are `dev`, `desktop`, `ci`
  and `office`. Their rules are loaded from TOML or JSON and validated at load,
  so invalid class data is an error before anything runs.
- **One lifecycle state machine per instance.** The states are `Defined`,
  `Starting`, `Running`, `Stopping`, `Stopped` and `Failed`. An illegal
  transition is a typed error. There is no destroy path of its own: a stop
  timeout ends in `Failed` with an event that says a human is needed, unless the
  instance's entry declares `hard_stop` (then the domain is destroyed at the
  stop timeout, an `instance.hard_stop` event says so, and the plan goes on).
  Waits read the instance's
  state once before subscribing, then follow the lifecycle events the driver
  pushes against a deadline on the contract's one clock.
- **Plan executor.** A `cdct::SwitchPlan` is data. `cwld` executes it in order,
  stops at the first failed step, emits the events and returns a typed report of
  what ran, what failed and what was never reached. A guest switch that finishes
  records the plan's displaced tenants in `cdct`'s holder table.
- **Crash recovery, no guessing.** A dirty mark is written before a start or a
  stop and cleared after a clean stop. `ensure_clean` resets an ephemeral
  instance before its next start; a dirty persistent disk is reported, never
  reset automatically. A plan journal records each step before it is attempted,
  so a half-run plan is reported as completed steps, one uncertain step and the
  steps not started.
- **The CI class and dispatcher.** One CI job is: ensure clean, start, run the
  job through the guest agent, stop, reset. The `cwld ci` dispatcher serves
  Forgejo jobs onto clean one-job instances; the Forgejo runner itself runs
  inside the instance.

## Boundaries

- The plan executor (`src/plan.rs`, `src/runtime.rs`) performs every side
  effect through the `cdrv` host and guest traits plus the `DiskReset` port. It
  does not run `virsh`, `zfs`, `systemctl` or `kubectl`, and it does not read
  sysfs.
- The Linux composition root (`src/linux.rs`, feature `clnx`) delegates host
  operations to `clnx`.
- The CI dispatcher's production adapters do run host tools: `systemd-run` and
  `systemctl` in `src/dispatch/units.rs`, and `curl` in `src/dispatch/http.rs`.
- The runtime destroys only what is declared. A failed stop stops the plan and
  needs a human; an instance whose entry sets `hard_stop` is destroyed through
  the contract's explicit destroy when its clean stop runs out of time, so a
  hung guest does not keep a passed-through card.

## Build and features

| Feature | Default | Effect |
|---|---|---|
| `clnx` | off | Links the `clnx` Linux drivers and enables `cwld follow`, `cwld reconcile` and the live ladder observer. |

```sh
cargo build                          # library, run-plan and ci
cargo build --release --features clnx
```

`Cargo.toml` names `cdct`, `cdrv` and the optional `clnx` as git dependencies
on branch `main`. To develop against sibling checkouts, pass a patch on the
command line instead of committing it, for example:

```sh
cargo --config 'patch."https://git.corbet.ch/corbet-infra/cdrv.git".cdrv.path="../cdrv"' test
```

## Command-line interface

| Command | Flags and arguments | Feature | Purpose |
|---|---|---|---|
| `cwld run-plan` | `--plan <PATH>`, `--dry-run` | default | Execute a switch plan against a logging fake driver. |
| `cwld follow` | `--config <PATH>` | `clnx` | Follow the conductor and execute every plan it grants. |
| `cwld reconcile` | `--config <PATH>`, `--dry-run`, `--print` | `clnx` | Define or redefine instances from the host file. |
| `cwld ci serve` | `--config <PATH>` | default | Serve as the CI dispatcher until SIGTERM/SIGINT. |
| `cwld ci check` | `--config <PATH>` | default | Validate a dispatcher configuration and print its pools. |
| `cwld ci scrub` | `<PATH>` (positional) | default | Remove one finished job's runner-owned directory. |

Exit status: `0` success, `1` error, and for `run-plan` also `2` when a plan
step failed. `--dry-run` and `--print` are boolean flags (no value).

### `cwld run-plan`

```sh
cwld run-plan --plan plan.json --dry-run
```

`plan.json` is parsed as a `cdct::SwitchPlan`; if that fails, it is parsed as a
`cdct::SwitchOutcome` and its `Plan` variant is used. An `AlreadyHeld`, `Wait`
or `Decline` outcome is an error. Without `--dry-run` the command fails with an
error, because no OS driver is linked into this binary.

The dry run opens a temporary state directory and prints the plan and each
step. It executes the plan against a fake driver that prints every call it
would receive; a hand-over resolves the card's inventory name to one synthetic
PCI function, `0000:01:00.0`, which is printed and never used. It then prints
the steps that were not run and either the failed step or the completion
count.

### `cwld follow` (feature `clnx`)

```sh
cwld follow --config /etc/cwld/host.json
```

`follow` reads the host file, loads the class data (house classes when
`classes` is absent), opens the runtime state under `state_dir`, registers the
declared instances, and prints a warning for every plan journal left by an
earlier process. When `ladder` is present it also starts the live ladder
observer. It then connects to the conductor's local socket, subscribes, and
runs every plan pushed as `Granted`; a plan that ran to its end is reported to
the conductor with `completed`.

Each plan connects the drivers afresh: libvirt, the Linux sysfs and kernel
drivers, the systemd manager that owns the desktop session (a container's own
system bus when configured), and Kubernetes.

Guest stops are handled as follows: a stop a plan made is ignored; a guest that
rebooted from inside is started again and keeps the card; a guest shut down
from inside causes `cwld` to ask the conductor to return the card to the host.

SIGTERM and SIGINT never cut a plan: while one runs the process exits after it,
and when idle it exits at once. When the conductor's stream ends, `follow`
returns an error and the process exits non-zero.

#### Host file

The host file is JSON (deployment data). Unknown fields are rejected.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | string | required | Host name carried by events. |
| `conductor` | path | required | Local control socket of the conductor. |
| `state_dir` | path | required | Runtime state: dirty marks, plan journals, reconcile records. |
| `classes` | path | none | Class data file (`.toml` or `.json`); house classes when absent. |
| `libvirt_uri` | string | `qemu:///system` | libvirt connection URI. |
| `inventory` | path | required | JSON GPU inventory with `name` and `functions[].address`. |
| `host_driver` | string | required | Driver the card returns to. |
| `holder_wait_secs` | u64 | `60` | How long a hand-over waits for the card's holders to leave. |
| `job_timeout_secs` | u64 | `120` | How long a systemd start or stop may take. |
| `desktop` | object | required | The desktop session that holds the card. |
| `argocd_namespace` | string | `argocd` | Namespace of the Argo CD Applications that own the GPU pods. |
| `render` | object | none | Render options; unset fields keep the library defaults. |
| `instances` | array | `[]` | Instances this host runs. |
| `ladder` | object | none | Live ladder observer; absent means the conductor only switches. |

`desktop`:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `unit` | string | required | System unit that owns the session. |
| `container_init_procs` | path | none | `cgroup.procs` file of a container's init scope. |
| `system_bus` | path | `/run/dbus/system_bus_socket` | System bus socket inside that container root. |
| `sunshine_unit` | string | none | Sunshine's unit when it is separate from the session. |
| `sunshine_in_user_manager` | bool | `false` | Whether that Sunshine unit is a user unit. |

`render` (all optional):

| Key | Type | Meaning |
|---|---|---|
| `machine` | string | QEMU machine type. |
| `emulator` | string | Emulator binary (absolute path). |
| `loader` | path | pflash code file. |
| `nvram_template` | path | NVRAM template. |
| `nvram` | path | Per-domain NVRAM file. |
| `opencore_iso` | path | OpenCore boot image of a macOS guest. |
| `apple_smc_osk_file` | path | File holding the AppleSMC OSK string. |
| `cpu_model` | string | Custom CPU model string. |
| `mmio64_mib` | u64 | 64-bit MMIO window in MiB. |
| `console_socket` | path | VNC socket for a spec that asks for a console. |
| `emulated_display` | bool | Keep an emulated display beside a passed-through card. |
| `hard_limit_extra_mib` | u64 | Extra MiB above the RAM claim for the domain's hard limit. |
| `device_roms` | array | Option ROM images of passed-through functions: `{ "address": "dddd:bb:ss.f", "file": "/absolute/path" }`; rendered on that function's hostdev only. |

`instances[]`:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `spec` | object | required | A `cdrv::InstanceSpec`. |
| `clean_stop` | array of strings | none | Program and arguments that halt a guest which ignores ACPI. |
| `bar_limits` | array | `[]` | Per-guest BAR size limits: `{ "bar": u8, "mib": u64 }`. |
| `hard_stop` | bool | `false` | When the clean stop has not ended the guest within its class's stop timeout, destroy the domain (event `instance.hard_stop`) and go on with the plan, so the card returns. |

`ladder`:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `node` | string | required | This host's Kubernetes node name. |
| `broker` | object | none | Shared model broker: `{ "service": "namespace/name", "port": u16 }`. |
| `guard` | object | none | Device plugin guard: `{ "resources": [string], "namespace": string, "labels": string }`. |
| `sampler` | object | none | Card sampler: `{ "interval_secs": u64 (>= 1), "gtt_delta_bytes": u64, "vram_full_fraction": f64 }`. |

### `cwld reconcile` (feature `clnx`)

```sh
cwld reconcile --config /etc/cwld/host.json
cwld reconcile --config /etc/cwld/host.json --dry-run --print
```

For every declared instance, `reconcile` renders the domain definition and
compares it with the last definition it recorded at
`<state_dir>/reconcile/<id>.xml`. It prints one `<id>: <outcome>` line per
instance:

| Domain state | Rendered equals recorded | Outcome |
|---|---|---|
| not defined | any | define, record, `defined` |
| defined or stopped | yes | `unchanged` |
| defined or stopped | no | redefine, record, `redefined` |
| running, starting, stopping, paused or failed | yes | `unchanged` |
| running, starting, stopping, paused or failed | no | `pending: redefine at next stop` |

`--dry-run` reports the same outcomes but defines and records nothing.
`--print` writes each rendered domain definition to stdout. If any instance
fails, the failure is printed to stderr and the command exits non-zero.

### `cwld ci`

```sh
cwld ci check --config ci.example.toml
cwld ci serve --config /etc/cwld-ci/ci.toml
cwld ci scrub /var/lib/forgejo-runner/slots/0/job.0123456789abcdef
```

- `ci check` loads and validates the configuration, then prints one line per
  pool: `pool <label> (<kind>): <n> slot(s), <mib> MiB per job`.
- `ci serve` reads the forge credential from
  `$CREDENTIALS_DIRECTORY/<forge.credential>`, builds the dispatcher, and
  serves until SIGTERM or SIGINT. A drain never cuts a job in progress.
- `ci scrub` requires an absolute path whose file name starts with `job.`, and
  removes that tree without following symlinks.

The dispatcher claims the oldest waiting job of a label with a free slot, asks
RAM admission, prepares a clean instance, mints or reuses an ephemeral
registration, runs exactly that job, and tears the slot down; the slot takes
its next job only after teardown succeeded. Waiting-job listing is the only
polling: it is skipped while every slot is busy. A run is treated as cancelled
when the runner prints `unauthenticated: unregistered runner`.

#### Dispatcher configuration

The configuration is TOML. Unknown fields are rejected.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `forge` | table | required | The Forgejo endpoint. |
| `cadence` | table | defaults below | Listing and claim timing. |
| `state_dir` | path | required | The dispatcher's own directory. |
| `state_root` | path | `/var/lib` | Where systemd keeps state directories. |
| `state_directory` | string | `forgejo-runner` | Runner account's state directory below `state_root`. |
| `credentials_root` | path | `/run/credentials` | Where systemd exposes a unit's credentials. |
| `slice` | string | `system.slice` | Slice the job units run in. |
| `pool` | array of tables | required | At least one `[[pool]]`. |

`forge`:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `api` | string | required | REST base, for example `https://forge.example/api/v1`. |
| `runner_url` | string | required | Forge root, for example `https://forge.example/`. |
| `runner_version` | string | required | Version reported by the runner protocol's `Register`. |
| `credential` | string | `mint` | File name of the read-scope credential in `CREDENTIALS_DIRECTORY`. |
| `include_user` | bool | `true` | Whether the token owner's own namespace is served. |

`cadence`:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `poll_ms` | u64 | `1500` | Listing interval while work was seen recently. |
| `idle_ms` | u64 | `4000` | Listing interval while idle. |
| `scope_ttl_s` | u64 | `60` | How long the scope derivation is reused. |
| `claim_ttl_s` | u64 | `120` | How long a claimed job is not offered again. |

`[[pool]]`:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `label` | string | required | Label jobs ask for. |
| `aliases` | array of strings | `[]` | Further labels the pool serves. |
| `kind` | string | required | `host` (transient unit per job) or `vm` (a CI-class instance). |
| `claim_mib` | u64 | required | RAM claim per job, in MiB. |
| `pickup_s` | u64 | `20` | Seconds without a task before the registration is given back. |
| `slots` | array of tables | required | The pool's slots. |
| `runner` | path | none | Host pools: the `forgejo-runner` binary. |
| `template` | path | none | Runner configuration template (JSON). Required for host and VM pools. |
| `properties` | array of strings | `[]` | Unit properties from the deployment. |
| `vm` | table | none | VM pools: how the clones are reached. |
| `run_as` | string | none | Account the runner process runs as. Required for host and VM pools. |
| `pre` | array of strings | `[]` | Host pools: command run before the runner starts. |
| `post` | array of strings | `[]` | Host pools: command run after the job ended. |
| `environment` | map of string to string | `{}` | Job environment, shared by every slot of the pool. |

Slot entry in `slots`:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `id` | string | required | Slot id. |
| `name` | string | required | Runner name the slot registers under. |
| `environment` | map of string to string | `{}` | Slot-only environment values; they replace pool values by name. |

`vm`:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `transport` | array of strings | required | Guest transport; the guest command is appended. |
| `ensure_clean` | array of strings | `[]` | Roll a dirty clone back first. |
| `wake` | array of strings | required | Start the clone; exit status `75` means the memory guard refused. |
| `sync` | array of strings | `[]` | Install the guest tools. |
| `reset` | array of strings | required | Power off and roll back to the clean snapshot. |
| `standby` | array of strings | `[]` | Boot clean and hibernate. |
| `guest_job` | string | `/Volumes/cache/bin/vm-guest-job` | Guest path of the job script. |
| `guest_tmp` | string | `/tmp` | Guest directory below which a job directory is made. |
| `credentials` | array of tables | `[]` | Credentials shipped with each job: `{ "name": string, "path": path }`. |
| `placement` | path | none | The placement view read by `ccid`. |
| `job_timeout_s` | u64 | `11400` | Seconds a guest job may run. |

An argument containing `{slot}` is expanded to the instance name. For a host
pool, a value in `environment` may contain `{unit}`, `{slot}`, `{job_dir}` and
`{credentials}`.

Configuration validation requires: `runner_url` to start with `https://` or
`http://127.0.0.1:`; `state_directory` to be a relative path below
`state_root`; `slice` to be a unit name ending in `.slice`; valid and unique
labels and aliases; valid slot names and unique slot ids; valid environment
variable names; and no `User=` property when `run_as` is set. A host pool needs `run_as`, `runner`
and `template`. A VM pool needs `run_as`, `template`, and a `vm` section with
`transport`, `wake` and `reset`.

#### Environment variables

| Variable | Used by | Meaning |
|---|---|---|
| `CREDENTIALS_DIRECTORY` | `cwld ci serve` | Directory holding the forge credential file named by `forge.credential`. |

`curl` additionally honours the host's trust-store variables such as
`SSL_CERT_FILE`.

## Class data

A class file is TOML or JSON and contains all four classes as top-level keys:
`dev`, `desktop`, `ci` and `office`. Unknown fields are rejected. Each class
has the same rule set:

| Key | Type | Values / meaning |
|---|---|---|
| `memory` | table | `{ "kind": "fixed", "mib": u64 }` or `{ "kind": "balloon", "min_mib": u64, "max_mib": u64, "size_classes_mib": [u64] }`. |
| `persistence` | string | `persistent` or `ephemeral`. |
| `reset` | string | `never` or `after_each_job`. |
| `gpu` | string | `none` or `gpu`. |
| `hibernation` | string | `never` or `when_idle`. |
| `handover_stop` | stop mode | Must be the clean stop mode (`StopMode::Clean`). |
| `exec` | bool | Whether the guest exposes command execution. |
| `free_page_reporting` | bool | Whether the guest reports free pages. |
| `readiness_timeout_secs` | u64 | How long a start may take. Must be greater than zero. |
| `stop_timeout_secs` | u64 | How long a clean stop may take. Must be greater than zero. |

`size_classes_mib` defaults to `[]`. Each entry must be one of `8192`, `12288`,
`16384` or `24576`, and when the list is non-empty its largest entry must equal
`max_mib`.

Per-class rules:

| Class | Memory | Persistence | Reset | GPU | Hibernation | Exec | Other |
|---|---|---|---|---|---|---|---|
| `dev` | balloon | persistent | never | none | any | false | — |
| `desktop` | fixed 24576 MiB | persistent | never | gpu | any | false | — |
| `ci` | any | ephemeral | after_each_job | none | any | true | must balloon or report free pages |
| `office` | balloon | persistent | never | none | when_idle | false | — |

A balloon must have `min_mib < max_mib`; a fixed claim must be greater than
zero; `exec` may be true only for `ci`.

The built-in `ClassCatalog::defaults()` data:

| Class | Memory (MiB) | Persistence | Reset | GPU | Hibernation | Exec | Free pages | Readiness (s) | Stop (s) |
|---|---|---|---|---|---|---|---|---|---|
| `dev` | balloon 1024–24576, size classes 8192/12288/16384/24576 | persistent | never | none | never | false | false | 300 | 120 |
| `desktop` | fixed 24576 | persistent | never | gpu | never | false | false | 300 | 180 |
| `ci` | balloon 2048–16384 | ephemeral | after_each_job | none | never | true | true | 600 | 120 |
| `office` | balloon 4096–24576 | persistent | never | none | when_idle | false | true | 300 | 180 |

`ClassCatalog::load` chooses TOML or JSON by the file extension; any other
extension is an error.

## Library

The crate forbids unsafe code and warns on missing documentation. Its modules
and main items:

| Module | Main public items | Purpose |
|---|---|---|
| `classes` | `ClassCatalog`, `ClassRules`, `MemoryRule`, `Persistence`, `ResetPolicy`, `DeviceRule`, `Hibernation`, `ParseError`, `LoadError`, `ValidationError`, `DESKTOP_MIB`, `DEV_SIZE_CLASSES_MIB` | Class data and its validation. |
| `lifecycle` | `Lifecycle`, `Trigger`, `TransitionError` | The per-instance state machine. |
| `plan` | `Hosts`, `PlanReport`, `StepFailure`, `StepError`, `HandoffStatus` | Plan execution and reporting. |
| `runtime` | `Runtime`, `CleanOutcome`, `RuntimeError` | Specs, lifecycles, dirty marks, journals and plan execution in one place. |
| `ci` | `CiJob`, `CiJobReport` | One CI job's ensure-clean/start/exec/stop/reset cycle. |
| `dirty` | `DirtyMarks`, `DirtyMark`, `DirtyReason` | One dirty mark per instance. |
| `journal` | `Journals`, `PlanJournal` | The in-flight plan journal. |
| `handoff` | `DisplacedHandoff`, `HolderHandoff`, `DaemonHandoff`, `DiscardHandoff`, `HandoffError` | Recording a switch's displaced tenants. |
| `recovery` | `RecoveryReport`, `DirtyReport`, `HalfRunPlan` | Reporting what a crash left, without resuming it. |
| `wait` | `Clock`, `SystemClock`, `WaitPolicy`, `WaitError` | Deadline waits over pushed lifecycle events. |
| `ports` | `DiskReset` (re-exported from `cdrv`) | Resetting an instance disk to its clean snapshot. |
| `store` | `StoreError` | Atomic JSON-on-disk state helpers. |
| `reconcile` | `Domains`, `Outcome`, `reconcile` | Rendering declared instances and defining domains. |
| `guest_stop` | `GuestStops`, `GuestStopReaction`, `restart_plan` | Interpreting a guest's stop and QEMU's shutdown reason. |
| `dispatch` | `config::CiConfig`, `config::build`, `flow::Dispatcher`, config, executor, forge, HTTP, units and VM-driver modules | The CI dispatcher behind `cwld ci`. |
| `linux` | `HostConfig`, `follow`, `reconcile_instances` | Host-file composition root (feature `clnx`). |
| `ladder` | `Counters`, `start` | Live ladder observation (feature `clnx`). |

`Runtime` provides `new`, `with_clock`, `with_wait_policy`, `classes`, `marks`,
`journals`, `spec`, `class_of`, `state`, `register`, `define`, `ensure_clean`,
`run_ci_job`, `execute_plan` and `recover`.

## Usage

Execute a plan without touching a host:

```sh
cwld run-plan --plan plan.json --dry-run
```

Follow a host's conductor and apply its plans:

```sh
cargo build --release --features clnx
./target/release/cwld follow --config /etc/cwld/host.json
```

A minimal host file (the omitted fields take their defaults):

```json
{
  "host": "host-a",
  "conductor": "/run/cdct/control.sock",
  "state_dir": "/var/lib/cwld",
  "inventory": "/etc/cwld/gpu.json",
  "host_driver": "example-driver",
  "desktop": { "unit": "desktop-session.service" },
  "instances": []
}
```

Validate a dispatcher configuration, then serve it:

```sh
cwld ci check --config ci.example.toml
cwld ci serve --config ci.example.toml
```

## Integration

- `cdct` is the conductor and the decision maker. `cwld` receives its
  `SwitchPlan` values, executes them, reports a completed plan, and hands
  displaced tenants back through the conductor's holder table.
- `cdrv` defines the host and guest traits and the `DiskReset` port that
  `cwld` executes against. `clnx` supplies the Linux implementations used by
  `cwld follow`, `cwld reconcile` and the ladder observer.
- The family repos `nixci` (CI platform) and `nixvm` (libvirt/KVM hosts)
  consume this crate. The CI deployment supplies the dispatcher configuration,
  unit properties and the forge credential.
- `cwld ci` replaces the former `runner-dispatch`, `runner-slot` and
  `runner-vm-slot` components.
- Disk reset is expected to be owned by the storage component `czfs`; `cwld`
  only calls the `DiskReset` port.

## State on disk

Under `state_dir`:

| Path | Content |
|---|---|
| `dirty/<hex-encoded instance>.json` | One dirty mark per instance. |
| `plans/plan-host.json`, `plans/plan-guest-<hex>.json` | One journal per unfinished plan. |
| `reconcile/<instance>.xml` | The last definition `cwld reconcile` recorded. |

The dirty marks and plan journals are written through a temporary file and a
rename. A missing file means "nothing written"; a state file that exists but
does not parse is an error.

## Build and test

The crate is edition 2024 and the repository pins the Rust `stable` toolchain
in `.prototools`. The equivalent manual commands are:

```sh
cargo fmt --all --check
cargo clippy --all-targets
cargo test
cargo test --features clnx
cargo build --release --features clnx
```

`cargo test` covers the default feature set; `cargo test --features clnx` also
compiles the Linux module's unit tests.

The test suites:

| File | Coverage |
|---|---|
| `tests/it/main.rs` | End-to-end runtime behaviour with a fake `cdrv` driver and a fake clock: class validation, lifecycle transitions, plan execution, timeouts, hand-over, hand-off counts, the CI job cycle, dirty-mark recovery and half-run plan reporting. |
| `tests/dispatch.rs` | The CI dispatcher with fake units, forge and VM drivers: job flow, spares, cancellation, drain, admission, teardown and the forge HTTP client. |
| `tests/reconcile.rs` | The reconcile outcomes, dry runs and refusals. |
| `tests/vmdriver.rs` | The VM driver: guest payload, line splitting, cancellation, no-task and reset behaviour. |

CI is declared in `.ci/ccid.toml`: the `rust` check uses the cargo actions
`fmt`, `test` and `clippy`. `.ci/jobs.json` defines the `verify` and
`portable-paths` jobs, and the workflows in `.forgejo/workflows/` are generated
by `ccid render` and hand the work to `ccid job-run`. `.ci/run-cached.sh`
checks the rendered files with `ccid render --check` and runs the selected
checks with `ccid cached --check`.

`deny.toml` holds the dependency-licence policy: `MIT`, `Apache-2.0` and
`Unicode-3.0` are allowed, with crate-specific exceptions for `cdct`, `cdrv`
and `cwld`.

## Releases

Each release on this forge (`https://git.corbet.ch/corbet-infra/cwld/releases`) holds the runtime as two files and `SHA256SUMS`:

| File | What it is |
|---|---|
| `cwld-v<version>-x86_64-unknown-linux-musl` | one static executable without the host drivers: the CI dispatcher (`cwld ci serve`) and everything that needs no libvirt |
| `cwld-clnx-v<version>-x86_64-unknown-linux-gnu` | the build with the Linux host drivers (feature `clnx`: `cwld follow`, `cwld reconcile`), dynamic against glibc and `libvirt.so.0`; a packager points it at its own libvirt |

They are built only when a release is dispatched (`ccid release`), and packagers fetch them by version and checksum.

## License

`LGPL-3.0-only WITH LGPL-3.0-linking-exception`; see `LICENSE`.
