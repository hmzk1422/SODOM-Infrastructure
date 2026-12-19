# Developer rules — SODOM / UETS

This is the onboarding page for anyone touching the codebase after today. It is written for people, not auditors: short, direct, and opinionated where the code already is opinionated.

For the broader conventions (causality, research integrity, execution safety), see [`docs/guide/rules.md`](./docs/guide/rules.md). This page is about **where things live and how to not break the build.**

## 1. `uets_tools` — treat every component like an independent library

`uets_tools/` holds shared ingestion, playback, database, and execution components. None of them are "part of" one strategy, venue, or runbook.

**The rule:** every component under `uets_tools` must ship with its own `readme.md` and be managed as if it were published separately.

That means:

- **One component, one directory, one job.** A component owns exactly one well-defined responsibility. If it starts doing two things, split it before anyone builds on it.
- **Detached code.** Do not hardcode a component to one symbol, one strategy, or one exchange. The code stays generic; everything else in the codebase just imports or invokes the library. A component should not know that OFMR exists unless it genuinely needs to.
- **Own `readme.md`.** Every component directory must include a `readme.md` recording at minimum:
  - Which SODOM-core version it was added in / last updated in
  - The developer who contributed it
  - How to use the library (entry points, config, example invocation)
- **Python entry point:** `main.py` at the library root, callable as `python -m uets_tools.python.<library>.main` when a headless call is needed.
- **Rust entry point:** add a `[[bin]]` in `Cargo.toml` pointing at `rust/<name>/main.rs`, then run `cargo run --release --bin <bin_name>`.

If you change a component's behavior, config, or command syntax, update its `readme.md` and the page it links from the same commit.

## 2. `uets_cold` — flexible, but match `example_strategy`

`uets_cold/strategy/` is research land. It is intentionally flexible — you can experiment there without breaking the live path — **but** a new strategy bundle must follow the same shape as `example_strategy` so the SODOM frontend and backend can discover and identify it.

**Required bundle shape** (`uets_cold/strategy/<name>/`):

```text
<name>/
├── trade.yaml      # research-side parameter source
├── features.py     # market events -> features
├── strategy.py     # pure decision logic; must not place orders
├── internal/       # helpers, loaders, indicators (implementation details)
└── tests/          # strategy-specific tests
```

- Keep helpers under `internal/` and expose them through `features.py` and `strategy.py` only.
- `trade.yaml` is the contract. Keep parameter names and units aligned with the matching hot bundle (`uets_hot/strategy/<name>/trade.yaml`) if parity is intended.
- `strategy.py` must not call exchange order APIs directly. It returns a decision; shared execution code owns sizing, account access, and routing.

A research strategy folder is **not** live-executable just because it exists on disk. It needs a hot bundle, worker registration, execution routing, and integration tests before it runs against real or simulated capital.

## 3. `uets_hot` — compiled live strategies go here, in bundles

`uets_hot/strategy/` holds the compiled Rust implementations. The same rule applies: match the `example_strategy` shape so the runtime can load, register, and route the bundle.

**Required bundle shape** (`uets_hot/strategy/<id>/`):

```text
uets_hot/strategy/<id>/
├── trade.yaml    # required: bundle identity, feature / rule / risk settings
├── feature.rs    # stable singular entry module
├── features.rs   # feature implementation (compatibility module)
├── strategy.rs   # pure rule: feature state -> Decision
├── worker.rs     # strategy-specific adapter if needed
└── internal/     # parsers, model internals, persistence
    ├── mod.rs
    └── settings.rs
```

**How to establish a new strategy:**

1. Create `uets_cold/strategy/<id>/` with the cold shape above.
2. Create `uets_hot/strategy/<id>/` with the hot shape above, including `trade.yaml` and `mod.rs`.
3. Register the module in `uets_hot/strategy/mod.rs`. A folder on disk alone does **not** make a strategy executable — only bundles compiled and registered by `mod.rs` are runnable in the Rust CLI.
4. Add parity evidence: the hot bundle must reproduce the cold bundle's features, decisions, and positions on the same inputs.
5. Add instance identity as `strategy@ticker` (for example `example_strategy@ethusdt` or `ofmr@btcusdt`). Every strategy/ticker pair gets independent feature, position, and account state.

Neither `feature.rs`/`features.rs` nor `strategy.rs` should open sockets or submit orders. Sockets, UDS framing, policy, barriers, order sizing, exchange connectors, and recovery live under `uets_hot/worker/`; strategy bundles plug into that runtime.

## 4. Coding conduct — tests are non-optional

Before you call a change done:

- **Run the Rust checks** from the repository root:
  ```
  cargo check
  cargo test --manifest-path uets_hot/Cargo.toml --lib -j1
  ```
- **Run the Python unit tests:**
  ```
  python -m unittest tests.test_production_and_playback -v
  python -m unittest tests.test_playback_runner -v
  ```
- **Run strategy-specific tests** inside the bundle you changed (for example `uets_cold/strategy/ofmr/tests/`), plus the focused parity test for that bundle.
- **Do not silently downgrade** an invalid setting, missing model, stale feed, or unsupported input into a success-shaped result. Fail with a useful error or expose the unavailable state.
- **Keep strategy/asset instance state isolated.** Do not leak position, feature history, or account state across `strategy@ticker` instances.
- **Update documentation with the code.** If you change behavior, configuration, or command syntax, update the component `readme.md`, the linked technical page, and `docs/guide/rules.md` in the same commit.

## 5. Quick checklist for adding a new strategy

- [ ] Cold bundle at `uets_cold/strategy/<id>/` matches `example_strategy` shape
- [ ] Hot bundle at `uets_hot/strategy/<id>/` matches `example_strategy` shape
- [ ] `trade.yaml` present in both, parameter meanings aligned
- [ ] Module registered in `uets_hot/strategy/mod.rs`
- [ ] Parity test added and passing (cold vs hot on identical inputs)
- [ ] Strategy-specific unit tests added and passing
- [ ] Component/library `readme.md` written or updated if `uets_tools` changed
- [ ] Workspace checks run: `cargo test`, Python unit tests
- [ ] `docs/guide/rules.md` updated if a convention changed

If any box is unchecked, the strategy is research only — it does not ship to the live path.