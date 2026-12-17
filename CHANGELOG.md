# Changelog

## Unreleased

- Add opt-in [explicit shared writes](docs/shared-memory/README.md#native-provider-explicit-writes-to-one-shared-space)
  for the Native Provider. A `shared_write` block names one `shared` or
  `project` space; the agent adds, updates or deletes one fact at a time with
  `qdrant_memory_shared_add`, `qdrant_memory_shared_update` and
  `qdrant_memory_shared_delete` through the Owner. Only explicit tool calls by
  the profile's default user write; extraction, prefetch and session end never do.
  The first add in a process checks that the credential's grant is the configured
  space; a mismatch turns shared writes off for every session of the process.
- Give every concurrent Hermes session memory. Sessions of one profile and
  configuration in one gateway process now share one writer. Before, every
  session after the first failed with `writer_busy` until the first one ended.
- Close a shared writer when its last session shuts down, the lease last. Another
  process or configuration, a Native Owner and injected services keep an
  exclusive writer and still get `writer_busy`.
- Invalidate transcript history only for the attaching session. A remaining
  session immediately replays work that another session's drain deadline deferred.

## 0.8.1 (candidate)

- Resolve the optional Native extraction key through Hermes after checking the
  profile home, verify the scoped value, expose the key in setup and document
  loopback extraction. See the [release notes](docs/releases/0.8.1.md).

## 0.8.0

- Require uncompressed responses from remote Qdrant REST endpoints before
  reading their bodies. The best-effort server compatibility check uses the
  same response policy. Embedded storage and gRPC data operations are unchanged.
- Add opt-in Native automatic extraction through a guarded, literal-loopback
  Runtime model client. The default Hermes-owned route remains unchanged;
  explicit memory tools and durable recovery continue using the same Runtime.

- Validate shared tool names and argument shapes before contacting the
  loopback Owner. Server-side authentication and validation remain in force.
- Raise the Hermes Native floor to v1.0.1. The independent CLI and the existing
  MCP SDK range (`mcp>=1.30,<3`) do not change. Add an opt-in [modern stdio entry point](docs/releases/0.8.0.md)
  that checks interpreter isolation and dependency versions before profile
  access. Its HTTP embedding transport uses HTTPX2, not a replacement for
  HTTPX throughout the dependency graph.
- Bound remote Owner lifecycle receipts to 8 MiB and reject unexpected
  response encodings. The general MCP stream is not subject to this size cap.
- Add Linux-first native platform qualification: narrow macOS jobs behind a
  trusted-base changed-path policy, run the full generic matrix plus a
  representative native macOS job on `main` and manual dispatch, remove
  feature-branch push duplication, and keep the required scan gate and release
  evidence semantics.
- Qualify Python 3.15 for Core Runtime, MCP and Remote profiles and the MCP
  distribution; add a Python 3.15 CI compatibility job and standalone lanes
  while keeping Python 3.11 as the minimum. Local embeddings remain blocked by
  the upstream ONNX Runtime wheel gap; Hermes Host declares `<3.15`.
- Add the reusable interpreter benchmark and Tachyon profiling guidance in
  [Python 3.15 qualification](docs/python-315.md) without changing production
  defaults.
- Correct the DSH guide to match the separately published Bundle
  `0.2.0-rc.7` and the explicit overlay: DSH `0.3.0-rc.3` only.
  The broken npm Bundle `0.2.0-rc.6` stays blocked.

- Bound HTTP embedding and Owner LLM JSON response bodies to 32 MiB and 4 MiB
  respectively. These clients request uncompressed responses and reject
  compressed responses; providers and proxies must honor identity encoding.
  This is defense in depth, not an HTTPX dependency fix.

- Protect corrected memories when a new ADD resolves to an occupied point.
  Exact-ID updates can still revert a correction. Ambiguous older writes
  remain available for [operator review](docs/operations.md#occupied-memory-ids)
  rather than overwriting the current record. The frozen temporal
  correction probe now passes 5/5
  ([result](docs/validation/mq-temporal-correction-v1/after-guard.md)).
- Fix a Hermes plugin update warning that misidentified a credential reference
  pattern as a shell command. The same seven URI schemes remain supported.

- Upgrade the controlled Qdrant Python client to 1.20.1, including its
  local-storage read hardening and standard JSON REST decoding. The public
  client range and tested server images remain unchanged. Older embedded
  stores containing custom Python payload objects may require the upstream
  [compatibility procedure](https://github.com/qdrant/qdrant-client/releases/tag/v1.20.1)
  before upgrading; normal Runtime payloads are stored as JSON data.

- Add an offline `health` JSON report for local Runtime setup. It distinguishes
  explicit configuration from implicit defaults and does not claim connectivity
  or cross-session verification without separate evidence.

- Measure retrieval quality using independent production top-8 and diagnostic
  top-10 requests. Shared Evaluation reports both profiles separately and
  retains its historical depth-10 metrics and precision denominator.
- Reject DigitalOcean v1 personal access, OAuth access and OAuth refresh
  token literals (`dop_v1_`, `doo_v1_` or `dor_v1_` followed by 64 lowercase
  hex characters) before admission. They are rejected, never redacted.
- Recognize Slack app and SendGrid credential literals. Screen search arguments
  before sending them from private tools, Shared Client, SharedReader, Shared
  Owner, stdio bridges, or remote clients. Detach caller-owned argument snapshots
  before validation so later mutation cannot bypass screening during connection
  setup or retries.
- Invalidate private recall by `(user, agent)` scope. A local add, update or
  delete drops cached recall only for the scopes named by that write. A write
  whose scope cannot be established still drops every in-process cache,
  including when its acknowledgement is lost. Delete payload identity fields
  are not a scope. A slow stored-point read rejects every cached scope until
  the fence is published. A delete-fenced upsert drops its in-process scope
  hint when marked SUPERSEDED so attribution maps do not retain finished work.
  Other devices, other profiles and direct collection edits stay outside this
  fence. Restart begins from an empty cache. The same fence applies when Native
  Owner is disabled.
- Invalidate private Hermes recall when a local memory mutation starts. A new
  background retrieval can populate the cache once the current data is readable.
- Validate retrieval fixtures and ranked evidence before reporting quality.
  Report relevance metrics as unmeasured for all-abstention fixtures.
- Correct operational p95 to use nearest rank. Some reported values move down
  one observation at the same sample count.

- Raise the hashed quality-evaluation lock to `opentelemetry-api==1.45.2`,
  fixing GHSA-mf5v-w3w3-f6cg / CVE-2026-126360 (quadratic traceparent parsing).

## 0.7.3

- Bind saved upgrade plans to the local Ledger write watermark, including the
  destination reset epoch, so local writes and resets invalidate stale plans.
- Verify embedded recovery points against the planned point count, embedding
  fingerprint and copied SQLite Ledger before publishing them.
- Reject corrupt recovery Ledgers and invalid recovery metadata. Preserve a
  recoverable checkpoint when verification cannot finish because profile disk
  space is low, allowing a retry with the same plan.
- Keep retrieval defaults, memory identity, stored payloads, authorization and
  MCP tool schemas unchanged. No data migration or re-embedding is required.

## 0.7.2

- Record a local Ledger write watermark in each upgrade plan. `apply` and
  `resume` compare it under the writer lease and refuse an interrupted plan
  when a local Runtime write crossed the stop-write boundary. The refusal keeps
  the old plan and backup reference and directs the operator to
  `upgrade plan --replace`. Plans saved without a watermark require the same
  replacement path.

## 0.7.1

- Keep an interrupted upgrade's phase, failure, step records and recovery-point
  reference when an operator runs `upgrade plan` again. Return the existing
  plan identifier with resume guidance instead of silently replanning.
- Add `upgrade plan --replace`. It archives the old plan and its backup
  reference before a new plan is saved, so a stale plan never requires deleting
  a control-plane file by hand.
- Re-read and revalidate the saved plan under the writer lease for `apply` and
  `resume`. A plan replaced while the lock was acquired is refused instead of
  overwritten.
- Adopt an embedded backup that exists on disk after a crash before its step
  record was saved. Verify its point count before reuse, and do not create a
  second recovery point or a second policy generation.
- Block `upgrade plan`, `apply` and `resume` on an admitted Shared Owner
  receipt whose event is not terminal. Reuse the existing read-only interlock,
  preserve terminal-event handling, and keep the existing reset, scoped-delete,
  failed-event and quarantined-event blockers.
- Recheck the Shared Owner state after taking the lease. After the existing
  Owner recovery flow clears the receipt, resume the same plan when it is still
  valid.
- Verify the committed policy record against the target and the live
  destination before reporting an interrupted activation as complete.

## 0.7.0

- Add a Runtime policy record per profile destination with the target policy,
  the accepted effective policy and the observed payload indexes. Point
  payloads, `schema_version=1` and the embedding identity sentinel are
  unchanged.
- Add shared operator routes `upgrade plan|apply|resume|status` to
  `hermes qdrant-memory` and `qdrant-memory --home`. `plan` and `status` never
  initialize, write the Ledger, run recovery, create an index or change
  configuration.
- Stop backfilling payload indexes on an existing collection during startup, a
  plain `init` or an MCP connection. `upgrade apply` creates only missing
  managed indexes, reports conflicting ones as blockers and never removes an
  extra index.
- Take an embedded recovery point at the stopped-writer boundary, reopen the
  copy and compare the point count before continuing. A remote apply requires
  explicit writer isolation and an operator-owned snapshot.
- Record `planned`, `applying`, `verifying`, `ready` and `failed` with
  per-step checkpoints, so a crash between an action and its record is detected
  on resume instead of repeated.
- Recommend and rehearse Qdrant Server 1.20.1 as the self-hosted baseline while
  the controlled environment keeps `qdrant-client==1.20.0`. The published
  dependency range is unchanged.
- Add a patch-upgrade rehearsal that keeps one volume across the 1.20.0 and
  1.20.1 images, copies the stopped volume and restores it into a fresh one.

## 0.6.3

- Declare the existing Hermes compatibility floor (`>=0.21.5`) in both native
  plugin manifests so directory and packaged installations enforce it as well
  as the Catalog. Runtime behavior and storage formats are unchanged.
- Resolve release tags to full commit SHAs in the Hermes installation examples
  and demo, matching the current CLI's immutable `--ref` contract.

## 0.6.2

- Retry durably failed Owner events by validating the persisted operation plan
  and requeueing only that event's failed operations. Quarantined events remain
  operator-controlled.
- Preserve the ledger format, Qdrant collection schema, embedding fingerprints
  and existing writer-lease behavior.

## 0.6.1

- Add an absolute request deadline to the Shared Owner listener so a partial
  request cannot pin an admission permit or a handler thread; a body shorter
  than its declared length is rejected before any Owner call. Make the Windows
  loopback bind exclusive and partition the Owner lifecycle backlog budget by
  capture authority (including Native Owner admission) while keeping a
  collection-wide ceiling.
- Translate a terminal remote tool failure into the documented
  outcome-unknown/retryable envelope in the stdio bridge instead of returning a
  non-retryable ExceptionGroup.
- Backfill legacy event authorities once per collection and persist a completion
  marker in the same transaction, so startup no longer rescans settled history.
- Keep unattributed Native admission rejections out of the collection-wide
  backlog total while retaining them for authorized retry or discard. Raise a
  dedicated `OwnerBacklogFull` error so only budget refusals take the retry or
  continue paths and other ledger failures still propagate. Count an authorized
  shared capture dropped by a full backlog as
  `native_shared_capture_backlog_full`, not as a policy denial.
- Retry a lifecycle receipt deferred by a full backlog after Runtime recovery
  frees capacity, then leave it for the next start if the budget is still full.
- Report a local remote-call validation failure as `request_not_sent`
  (non-retryable, no replay) instead of a transport error.

- Add an authenticated Owner lifecycle retry action that accepts an event ID
  and re-enqueues the immutable plan already stored with its durable receipt.
  The control response does not return candidate content, so native adapters
  can recover an accepted turn without storing candidate text in the host log
  or extracting it again.

## 0.6.0

- Allow 15 minutes per model artifact within a 30-minute total network budget
  during explicit preparation. Size and hash validation and atomic cache
  publication stay in place. The CPU CI job budget is now 60 minutes.

- Add explicit, read-only inspection and import of Codex v1/v2 semantic memory
  artifacts, with previews, operation tracking and scoped result verification.
  Credential-shaped content, code fences and unsupported source artifacts are
  excluded from import plans.
- Add portable, size-bounded JSON/Markdown handoff packages with checksum and
  record-fidelity verification. Native adoption remains `HANDOFF_PENDING` until
  the destination actually confirms it. Uninstall preserves stored memories and
  exports.
- Anchor artifact reads to checked file descriptors on macOS/Linux and native
  handles on Windows. Windows rejects reparse points and remote volumes and
  creates handoff directories with private, persistent ACLs.
- Validate the Codex plugin with real subscription-account tests locally and a
  protected, synthetic-only Codex/Ollama Cloud lane. Fixed client requirements
  remain separate from the exact Runtime main revision admitted by preflight.
- Supersede quarantined events when a scoped deletion removes their scope. A
  later retry cannot recreate memories in the deleted scope.

## 0.5.5

- Upgrade the optional local CPU embedding backend to the upstream FastEmbed
  0.9.1 release and remove the temporary metadata-only compatibility wheel
  builder used for Pillow 13.
- Keep the model revision, vector dimensions, collection schema, and embedding
  behavior unchanged.

## 0.5.4

- Internal maintainability release. Long provider, CLI, ledger, migration,
  gateway and shared-service functions now delegate to named helpers. Callers
  see the same behavior, error types and messages.
- Record an initialization failure and then re-raise the original exception
  explicitly. Teardown handlers catch `Exception`, so `SystemExit` and
  `KeyboardInterrupt` propagate as Python expects.
- Name the duplicated operator messages and configuration hints. This removes
  the copy-paste drift risk in provider, reset and setup errors.
- Tests give every assertion its own failure signal and keep a single
  invocation inside `pytest.raises` blocks. A failing setup call can no longer
  be reported as the expected contract violation.
- No collection schema, point identity, Ledger schema, scope, configuration
  schema, public tool schema, or minimum Hermes version changed. Existing
  memory data needs no migration.

## 0.5.3

- Add an explicit, synchronized provider lifecycle. A failed initialization
  cleans up that attempt before the provider can be retried. Lifecycle hooks and
  tools no longer touch missing resources, and they do not report an unwritten
  event as persisted.
- Keep a writer lease until native listeners, workers, and owned resources have
  shut down successfully. Stop event admission before worker-exit cleanup, and
  preserve checkpoint fail-closed behavior when a required checkpoint cannot
  be stored.
- Return redacted, structured unavailable errors from tools and empty results
  from safe prefetch paths. After cleanup completes, a host may explicitly
  reinitialize the same provider instance. The Runtime does not poll a busy
  writer lease in the background. On hosts that do not reconstruct a failed
  provider, restart Hermes after the competing writer exits.
- No collection schema, point identity, Ledger schema, scope, configuration,
  public tool schema, or minimum Hermes version changed. Existing memory data
  needs no migration.

## 0.5.2

- Classify an interrupted remote write as an unknown outcome, not as a final
  rejection. A restart cut, a reset stream or a timeout is retryable. So are a
  408, a 429, a 502, a 503, a 504 answer and an explicit Owner retry verdict.
  Each reports `retryable: true` with the identifier to replay.
- Replay one interrupted remote request inside the adapter. Each attempt keeps
  the same `request_id` or `event_id`, so the Owner returns its stored receipt
  and the write converges on one record.
- Keep authentication, redirect, TLS, scope, revision and business rejections
  non-retryable. An admitted request that needs operator recovery reports
  `recovery_required`, and the Owner keeps the request. Replay the same
  identifier after the recovery finishes.
- Report the `replay` key in the `remote-call` and `remote-event` error
  envelope. See `docs/design/remote-write-retry-adr.md`.

## 0.5.1

- Let `retry` admit an enrolled protected destination through its explicit
  `--policy` input. The documented recovery command previously failed closed on
  every enrolled destination, so terminal Runtime work could not be requeued.
- Resolve `--home` before read-only state access so a relative profile path
  behaves like the same absolute path instead of failing with a path URI error.
- Pin the documented install reference to the `v0.5.0` tag target, so the
  README, the demo script and the release contract name the released commit.
- Let the HTTPS MCP listener reuse its loopback port on POSIX. Accepted
  connections left the address in TIME_WAIT, so an immediate restart failed with
  an address-in-use error. Windows keeps the option off.

## 0.5.0

- Declare MCP and uvicorn in both Hermes plugin manifests so the optional
  Native Owner remote listener has its dependencies on every supported host.

- Preserve the host lock's security overrides in compatibility CI. Use a pinned
  PM that carries Pillow 13 through exported-requirements installs and validates
  the resulting environment against the tested host lock.

- Add opt-in HTTPS MCP, provisioned device grants, Native Hermes Owner extraction
  and Pi lifecycle support through the existing Runtime and Ledger. Keep one
  active Owner and private defaults. See the versioned release notes.

- Breaking configuration change: non-loopback embedding endpoints now require
  HTTPS even without a credential. Before upgrade, put a trusted TLS proxy in
  front of a remote embedding service. For a service on the same host, use a
  loopback address. Keep its model and dimensions unchanged. Loopback HTTP
  remains supported.
- Clear Lifecycle and shared admission receipts during an authorized destination
  reset, and treat an uncommitted lifecycle receipt as pending replay work, so a
  cleared conversation cannot be re-created on the next Owner start.
- Refuse Shared Owner admission overflow with 429 instead of blocking the accept
  loop, and stop capping the HTTPS listener by accepted connections so idle local
  sockets cannot turn into a global 503 before authentication.
- Include visibility in newly written shared point identities and constrain the
  duplicate-add lookup to the caller's marker/space/visibility boundary. Existing
  records remain readable and deduplicate within their own visibility.
- Keep the organization Snyk token out of contributor-controlled code paths.
  Dependency scanning runs only from `main`. Pull requests and branch pushes
  verify exact pins and sha256 hashes with a credential-free job.

## 0.4.0

- Add an opt-in single-owner authenticated loopback service and stdio bridge for
  explicit shared memory. Preserve Hermes Native Provider and private defaults.
- Enforce fixed-space grants, read-only access, legacy isolation, revision conflicts
  and durable request replay through the existing Runtime/Ledger/WriterLease.
- Interlock legacy mutations/destructive maintenance while shared plans remain
  unfinished. Operator retry and owner recovery remain available.
- Add independent-process embedded/Server acceptance tests, reproducible retrieval
  and latency evaluation, and English/Chinese operational documentation.

## 0.3.0

- Add optional, explicitly selected CPU embeddings with revision-pinned model
  artifacts, SHA-256 verification, offline startup and rejection of input beyond
  the model's 128-token limit. Ollama and OpenAI-compatible defaults/identities
  remain unchanged. The CPU dependency set is an optional `local` extra.
  Model preparation syncs artifact/marker contents before publication and syncs
  directory metadata on POSIX. Sync failures do not publish partial caches.
- Add trusted `prepare-model` and `setup` CLI commands. Setup requires an
  embedding choice, initializes only a new private embedded profile, preserves
  writer ownership/recovery and refuses configuration changes on repeat calls.
  The four conversational MCP tools and existing storage format are unchanged.
- Close read-only recovery-inspection SQLite connections on success, early
  return and query failure, without relying on garbage collection.
- Documentation: keep the version-locked installation ref and the demo script
  pin aligned with the tagged release commit.
- CI: add a host pin compatibility job. It reconciles the plugin's dependency
  specifiers with the tested Hermes hosts' pins on Python 3.11 and 3.14. The
  job includes optional extras and dependency groups. It also co-resolves the
  shared pins through the pinned dependency builder.

## 0.2.2

- Support MCP Python SDK 1.x and 2.x through their respective server handler
  APIs. Keep the four scoped tools, validation and sanitized errors consistent.
- Expand the optional MCP dependency to `mcp>=1.30,<3`. Preserve the Qdrant
  client's compatible `httpx` dependency and exercise both SDK majors in CI.
- Preserve storage schema, scope, explicit-write semantics and recovery behavior.
  No data migration is required.

## 0.2.1

- Separate explicit writes from automatic factual relation adjudication. CLI,
  MCP and Hermes deduplicate canonical text within scope without an LLM.
  Different texts are saved even at cosine similarity 1.0. Automatic extraction
  retains SAME/SUPERSEDES/CONFLICT/UNRELATED behavior.
- Clarify PyPI Runtime, metadata-only MCP distribution and catalog versions.
  Add public release notes and active-version consistency coverage.
- Preserve schema-v1, deterministic IDs, embedding fingerprint and durable
  ledger/migration contracts. No data migration or new runtime dependency.

## 0.2.0

- Prepare the first PyPI Runtime release with the existing standalone CLI and
  optional MCP extra. Add wheel/sdist acceptance and GitHub OIDC publishing.
  Preserve Hermes discovery, data schema, deterministic IDs and ledger semantics.

- Publish a deployment-focused security guide and concise compatibility evidence.
  Keep preparation records outside the published source tree.
  Retain public release notes and immutable validation references.

- Persist transcript author provenance across restart and continuation. Fail closed
  on unknown or mixed history before supplementary extraction, retain provenance
  across destination reset, and preserve explicitly attributed per-turn writes.
  Deny recall if durable author or session-transition admission fails.

- Document MCP as an additional compatibility interface for the Hermes memory
  plugin: four explicit tools, source-preview installation, client validation
  and sequential sharing limits. Record the tested merged snapshot separately
  from historical v0.1.0/catalog certification.

- Contain explicit standalone migration/export file arguments within the trusted
  invocation working directory before service or file content access, including
  symlink resolution. Preserve Hermes operator CLI behavior.
- Exercise standalone Python APIs and official in-process MCP protocol boundaries
  alongside installed subprocess acceptance, and simplify maintenance setup while
  preserving readiness, recovery and reverse-order resource cleanup.

- Add host-independent profile/runtime construction, scoped JSON CLI CRUD and
  an optional official-SDK local stdio MCP adapter sharing the durable backend
  with Hermes. Preserve distribution/provider discovery and Hermes CLI behavior.
- Add no-Hermes subprocess and official MCP acceptance, with a required six-job
  Linux/macOS/Windows standalone compatibility matrix.

- Documentation: lead both READMEs with the official Hermes Plugin Catalog
  install (`hermes plugins install qdrant-memory`). The pinned-URL and tag
  installs remain as the version-locked alternatives. The entry is listed as
  community-maintained.
- Documentation: add the catalog integration acceptance record
  ([catalog-integration-acceptance.md](docs/validation/catalog-integration-acceptance.md))
  for the fresh-profile end-to-end run.

- Documentation: align the README install pin with the commit the `v0.1.0`
  tag points to.

- Documentation: add a condensed demo recording and a reproducible demo
  script (`scripts/demo.sh`) to both READMEs. The recording stays in the
  repository. The text script ships with the source distribution only.

- Documentation: lead both READMEs with the pinned-release install through the
  Hermes CLI, add a short positioning section, and fix the Chinese install
  wording.
- Documentation: pin the recommended install to the release commit SHA.
  `hermes plugins install --ref` requires a full 40-character commit SHA and
  does not accept tags.

## 0.1.0

Limited technical preview. Released 2026-10-09. The re-publication retargets
the `v0.1.0` tag to this record commit.

- Hermes compatibility range: minimum v0.21.5 (v2026.9.24). The required CI
  matrix validates the minimum release and the latest Hermes `main`.
- Scoped deletion intents are versioned and explicit. A literal agent id `*`
  is an ordinary scope and never selects all agents. A pre-versioned intent is
  refused (`scope_delete_legacy_intent`) until resolved with
  `delete-all --resolve-legacy single_agent`, or `--resolve-legacy all_agents`
  when the recorded agent is `*` or absent. The `delete-all` result `scope`
  field reflects the versioned intent.
- `--all-agents` deletions fence prepared writes and supersede pending turn
  events in single bounded passes. Multi-scope runs recover from interruption
  without widening the recorded scope set.
- CI: add a CodeQL workflow that analyzes the Python sources and the GitHub
  Actions workflows with the `security-extended` query suite on pushes to
  `main`, on pull requests and on a weekly schedule. Results appear as
  code-scanning alerts.
- CI: enable grouped weekly Dependabot version updates for the Python
  dependencies and the GitHub Actions pins. Dependabot pull requests run the
  lint, test and platform jobs. The credentialed scans stay skipped by design
  and re-run on `main` after merge.

- Merged PR #10: durable destination reset intents and crash recovery, scoped
  deletion fences, terminal payload scrubbing, resource cleanup, platform matrix
  and separate latest-Hermes tracking.
- Merged PR #11: commit-time fences for prepared UPSERT replay across point IDs
  sharing content, retained-history lookup indexes, and installed-wheel upstream
  discovery/manifest checks.
- Merged PR #12: migration terminal-state accounting and bounded ledger replay,
  additional hard process-exit reset tests, and refreshed release evidence.
- Migration verification exposes sanitized `migration_superseded` conflicts.
  Mixed failed/superseded plans report incomplete progress before terminal conflicts.
  Progress counts use bounded primary-key lookups without reading payload bodies.
- Verification raises `migration_incomplete` with `--resume --retry-failed`
  guidance while failed or missing records remain, ahead of any superseded conflict.
- Provider discovery and registration import without runtime dependencies, so
  `hermes memory setup` works on a fresh home before Hermes prepares them.
- Memory inventory, export and scoped deletion: read-only `list` with ledger
  backlog counts and portable `export` in the Mem0-importable shape (re-import
  with `migrate mem0`). It also adds a durable scoped `delete-all` with reset-style
  intent, prepared-write fencing, `--dry-run`/`--confirm` and fail-closed
  recovery.
- Scoped-deletion hardening: `delete-all` also invalidates admitted-but-
  unprocessed turn events for the scope and supports `--all-agents` (strict runs
  report `other_agent_scopes` when other agent scopes still hold memories).
  Resumes are idempotent, and `export` streams records for large scopes.
- Release and community readiness: data-flow/privacy guidance in the READMEs,
  pinned release installs and release notes, and CONTRIBUTING and SECURITY
  policies. It also adds issue/pull-request templates, release reports organized
  under docs/releases, and package `readme`/`urls` metadata.
- Merged PRs #13 (documentation sync) and #14 (`migration_incomplete` ordering in
  verify mode). Post-merge main `f6a2e97` passed CI, the six-job platform matrix
  and executed authenticated Cloud integration, with the earlier `32bd4e7`
  snapshot retained in [validation evidence](docs/validation.md).

Initial standalone dense-memory provider: Hermes LLM inheritance, Ollama and
OpenAI-compatible embeddings, scoped Qdrant storage, and a durable
turn/operation ledger. It also includes cached recall, exact builtin mirroring,
tools, setup and maintenance CLI, and Mem0
source-ID migration with resumable verification. Hybrid/rerank and vector reuse
remain future work. Minimum complete Hermes contract: v2026.9.24.

Checkpoint v2 durably archives compression evidence. Setup uses the native schema
wizard. Reset clears session bookkeeping, bounded shutdown retains local writer
ownership during slow I/O, and stats persists dedupe decisions and active cache
samples. Migration compares physical destinations and revalidates resumed SKIPs.
CI exercises real Server REST/gRPC and minimum plus latest-main host contracts.

Pre-release hardening also fences retries of previously prepared writes after a
scoped delete, including same-content writes that use a different point ID. A
newly admitted post-delete write is still allowed. Targeted SQLite indexes keep
replay,
open-operation and delete-fence lookups efficient as idempotency history grows.
The latest-Hermes lane installs the built plugin distribution and loads its
provider entry point. It checks the manifest parser against current Hermes main
on Python 3.11 and 3.14 while recording the exact host SHA.

Includes English and Chinese READMEs, complete English Python docstrings, and
architecture and recovery guides. It also includes staged-snapshot Ruff pre-commit
checks and parallel lint/test/dependency/code CI jobs with an always-run required gate.
