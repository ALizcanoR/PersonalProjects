# Implementation Plan — Telefonia por Cable S.A de C.V Kafka serials count

## Problem and approach
Create a virtual DataMiner connector in C# that reproduces `ont_every5.py` behavior, exposes all CLI options as read/write parameter pairs, publishes required runtime metrics for trending, and follows Skyline connector/QAction/NuGet guidelines.  
Implementation will be phased to support manual validation after each phase.

## Connector Map (target identity)
- **Name**: Telefonia por Cable S.A de C.V Kafka serials count
- **Description**: Kafka serials count from the files resulting of the Kafka consumer process
- **Version**: 1.0.0.1_DIS
- **IntegrationID**: DMS-DRV-9999
- **Provider**: Skyline Communications
- **Vendor**: Telefonia por Cable S.A de C.V
- **VendorOID**: 1.3.6.1.4.1.8813.2.655
- **DeviceOID**: 13
- **Connection Type**: Virtual (no device communication)

## Scope mapping from Python to connector
- Keep cycle model: discover recent `.gz` files, parse supported JSON shapes, resolve ONT key priority (`Key`, `key`, `Id`, `id`), compute deltas, cleanup by TTL, persist state atomically, rotate cycle logs, support graceful stop between cycles.
- Implement local-time timestamps (as requested) for last run time and runtime/status values.
- Include overlap guard so no concurrent cycle processing occurs.
- Keep Start/Stop gate (`0=Stop`, `1=Start`) and add manual **Run Now** trigger path.
- Start toggle immediately triggers a processing cycle and cycle-running is asserted during execution.
- Startup restores the last persisted snapshot metrics from the status file before the first cycle completes.

## Parameter model (planned, to be finalized against actual protocol map during implementation)

### A) Mandatory metadata/controls/configuration (all configurable options as read/write pairs)
- Input folder (`--folder`) — read/write pair.
- Output folder (`--output`) — read/write pair.
- Interval minutes (`--interval`) — read/write pair, numeric gauge.
- State filename (`--state-filename`) — read/write pair.
- State TTL hours (`--state-ttl-hours`) — read/write pair, numeric gauge.
- Log retain days (`--log-retain-days`) — read/write pair, numeric gauge.
- Max workers (`KPA_WORKERS`) — read/write pair, numeric gauge.
- Use threads (`KPA_USE_THREADS`) — read/write pair, togglebutton.
- Processing enabled Start/Stop — read/write pair, togglebutton, default `Stop` (0).
- Run now command — write button on PID 118 with `Message` caption `Run Now` and a single discreet button entry.
- All write parameters use `setter="true"` and each read/write pair now uses consecutive IDs with no gaps.

### B) Mandatory runtime/trending/status outputs
- Total ONT (current known ONTs) — trended numeric parameter.
- New ONT per cycle — trended numeric parameter.
- Removed ONT per cycle — trended numeric parameter.
- Read files per cycle — trended numeric parameter.
- Last run time — status parameter updated after each cycle (local time text).
- Total duration of last run — numeric duration parameter (ms or s, finalized in XML design).

### C) Recommended operational status parameters
- Last cycle result (Success/Skipped/Error).
- Last error text (sanitized short message).
- Is cycle running flag.

> Final IDs, pages, groups, timers, triggers, and actions will be assigned in ascending order after reading the existing `protocol.xml` during implementation phase 1.

## Selected official tooling and NuGets
- **Skyline SDK/template/tooling**:
	- `Skyline.DataMiner.VisualStudioTemplates` (if scaffold/update needed).
	- `dataminer-validator` for repeated protocol validation and final validation.
	- `dotnet build` / `dotnet restore` for compile gates.
	- Compare/Major Change Checker review planned for shipped behavior impact.
- **NuGet packages**:
	- `Skyline.DataMiner.Dev.Protocol` (mandatory Dev Pack for QActions).
	- `Skyline.DataMiner.Utils.Protocol.Extension` (bulk parameter/table helpers where useful).
	- `Skyline.DataMiner.Utils.SafeConverters` (safe conversions from DataMiner values).
	- `Skyline.DataMiner.Utils.SecureCoding` when JSON deserialization is used (with secure deserialization API).

## Interaction update rule
- After each interaction, if scope, decisions, or implementation progress changes, update both plan files before continuing:
	- `C:\Users\Arturo\.copilot\session-state\78685b35-88c7-4111-a653-1be557f326bc\plan.md`
	- `D:\GitHub\SerialCounts\Documentation\connector_migration_plan.md`

## Phases (with manual checks between phases)

### Phase 1 — protocol.xml structure and connector wiring (**Status: Completed**)
1. Build Connector Map from existing `protocol.xml` (IDs, pages, groups, timers, triggers, actions, QActions, next free IDs).
2. Apply connector identity metadata exactly as provided.
3. Set connector as **Virtual** connection type.
4. Add all required read/write parameter pairs for all script CLI/env options.
5. Add Start/Stop toggle pair with default `Stop` and Run Now control path.
6. Add metric/status parameters (trending-enabled where required).
7. Add/adjust groups, timers, triggers, actions to support:
	- periodic cycle execution,
	- startup initialization,
	- manual run-now execution,
	- processing gate and overlap guard integration points.
8. Validate `protocol.xml` structure after milestone edits (schema-safe cadence, not only end).

**Manual validation checkpoint (user):** parameter presence/types/defaults/trending/layout/wiring correctness.

### Phase 2 — C# QAction implementation (**Status: Implemented, build clean**)
1. Regenerate `QAction_Helper.cs` from updated XML.
2. Implement shared logic in precompiled helper QAction (or shared class per connector conventions):
	- load/save state atomically,
	- discover recent files by interval,
	- parse `.gz` JSON (supported object shapes),
	- extract ONT keys with precedence,
	- compute new/removed totals,
	- TTL cleanup,
	- hourly log append and retention cleanup,
	- duration measurement and status updates.
3. Implement startup QAction flow: initialize folders/state and publish initial counters/status.
4. Implement periodic cycle QAction flow controlled by Start/Stop.
5. Implement manual Run Now trigger route with same processing function and overlap guard.
6. Use bulk reads/writes and avoid magic numbers via generated constants.
7. Apply required exception handling/logging patterns per QAction guidelines.

**Manual validation checkpoint (user):** runtime behavior equivalence with Python logic and parameter update correctness.

### Phase 3 — validation, packaging, and handoff
1. Run targeted restore/build for affected QAction projects/solution.
2. Run official DataMiner validator for protocol solution.
3. Run compare/Major Change Checker review if connector behavior impacts existing deployments.
4. Prepare packaging path:
	- SDK-style publish flow when applicable, or
	- official DataMiner packager flow for classic connector layout.
5. Produce requirement traceability table (`ont_every5.py` behavior -> connector parameter/group/QAction/output metric).

**Manual validation checkpoint (user):** final review before deployment/install.

## Todos
1. Execute phase 3 validation/build/compare/packaging steps and produce traceability evidence.

## Notes and considerations
- Read/write pair rule is applied to every passed option, including `state-filename`.
- Numeric options are modeled as gauge parameters; binary options as togglebutton parameters.
- Timestamp handling is local time by requirement.
- The implementation will avoid broad/silent failure behavior; cycle errors will be surfaced through logs/status parameters.
- `connector_migration_plan.md` will be updated to reflect this phased plan after plan approval and during implementation kickoff.
