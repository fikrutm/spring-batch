# Person Salary Batch (Kotlin + Gradle)

A Spring Batch (5.x / Spring Boot 3.3.4, Kotlin) demo job that parses a
`persons.xml` file, validates and persists each record, sums the total
salary, and demonstrates every listener type plus restart-aware exit status
management.

## Run it

```bash
./gradlew bootRun
```

(No Gradle wrapper jar is bundled — it's a binary. Run `gradle wrapper` once
locally to generate `gradlew`/`gradlew.bat`/`gradle/wrapper/gradle-wrapper.jar`,
or just use your own `gradle bootRun`.)

```bash
./gradlew build
java -jar build/libs/person-salary-batch-1.0.0.jar
```

## Job flow

```
validateInputStep  →  personStep  →  (branch on personStep's ExitStatus)
  (Tasklet:            (chunk step:      │
   fail fast if          read all of       ├── STOPPED             → stopAndRestart(personStep)
   file missing)         persons.xml,      │
                         validate, stage   ├── COMPLETED WITH SKIPS → notifyOnSkipsStep → salarySummaryStep
                         to `person`       │
                         table, skip       └── COMPLETED (no skips) → salarySummaryStep
                         invalid rows)
                                                                            │
                                                        (either path converges here)
                                                                            ▼
                                                                   salarySummaryStep
                                                                            │
                                                                            ▼
                                                                   exportItPersonsStep
                                                             (read department='IT' from
                                                              `person` table, write to
                                                              person_it_only.xml)
```

- **validateInputStep** (Tasklet) — fails fast if the input file is missing/empty.
- **personStep** (chunk, size 3) — `StaxEventItemReader` + JAXB → `PersonProcessor`
  (validates salary, throws `InvalidSalaryException` for skippable rows) →
  `JdbcBatchItemWriter` (persists valid rows, including `department`, to the
  `person` table).
- **notifyOnSkipsStep** (Tasklet) — only runs when personStep's ExitStatus is
  `COMPLETED WITH SKIPS`; a stand-in for paging/alerting.
- **salarySummaryStep** (Tasklet) — **owns the aggregation**. Queries the
  `person` table for count/sum and writes the result into the Job's
  `ExecutionContext`. Only reached if personStep actually completed.
- **exportItPersonsStep** (chunk, size 3) — `JdbcCursorItemReader` selects
  `WHERE department = 'IT'` from the now-staged `person` table, and
  `StaxEventItemWriter` writes those rows to `person_it_only.xml`
  (`app.output.resource`, default `file:output/person_it_only.xml`). Runs
  after `salarySummaryStep`, so it only ever reads a fully staged table.

## Why aggregation moved to a Tasklet (not a listener)

Earlier versions of this project accumulated the running salary total in a
singleton bean, updated from a listener callback, and read back out in
`JobExecutionListener.afterJob()`. That's a common but leaky pattern:

- **Listeners are supposed to be observers**, not owners of business state.
  Mixing "log that something happened" with "compute the actual business
  result" makes both harder to test and reason about independently.
- **It isn't restart-safe.** A singleton Spring bean's state lives only in
  the current JVM. If the process crashes and you relaunch to resume a
  STOPPED/FAILED job, that bean starts from zero — but the chunk step
  resumes from wherever the `ExecutionContext` says it left off. The two
  would silently disagree.
- **`SalarySummaryTasklet` fixes this** by re-deriving the total from what's
  actually durably persisted (the `person` table) as its own explicit unit
  of work, after the chunk step, and only when the chunk step's outcome
  says that's meaningful. `JobExecutionListener` now only *reads* the
  result the tasklet already computed and stored in the Job's
  `ExecutionContext` — it never computes anything itself.

## Exit status management for restart (the other fix)

Two concrete changes here:

1. **`PersonStepListener` had a bug**: it relabeled *any* step with
   `skipCount > 0` as `COMPLETED WITH SKIPS`, including a step that was
   actually `STOPPED` or `FAILED` (both of which can also have skips). It now
   checks `stepExecution.status == BatchStatus.COMPLETED` first — a
   stopped/failed step keeps its real `ExitStatus`, because restart
   correctness and the job flow's `.on(...)` transitions both depend on that
   being accurate.

2. **`STOPPED` and `FAILED` are now explicitly handled**, not just the happy
   paths:
   - **STOPPED** — `PersonChunkListener` is a skip-ratio circuit breaker: if
     the cumulative skip ratio for personStep exceeds
     `app.batch.skip-ratio-threshold` (default 50%), it calls
     `stepExecution.setTerminateOnly()`. The framework then throws a
     `JobInterruptedException` at the next chunk boundary, marking the step
     and job `STOPPED`. `BatchConfig`'s job flow wires
     `.on(ExitStatus.STOPPED.exitCode).stopAndRestart(personStep)`, which
     both ends the job as `STOPPED` *and* tells Spring Batch which step to
     resume from on restart. Try it:
     ```bash
     ./gradlew bootRun --args='--app.input.resource=classpath:input/persons-high-invalid-rate.xml'
     ```
   - **FAILED** — left to Spring Batch's default behavior (no explicit
     transition needed: an unmatched, worse-than-COMPLETED exit status ends
     the job as FAILED automatically). `JobExecutionListener` enriches the
     `ExitStatus` description with the actual exception message(s) from
     `jobExecution.allFailureExceptions`, so the *reason* is visible in the
     final log line — without touching the exit *code*, which restart
     eligibility depends on. Try it by pointing `app.input.resource` at a
     nonexistent file: `validateInputStep` fails immediately.

### How restart actually works here

Restart in Spring Batch means: relaunch with the **same `JobParameters`**
(no `RunIdIncrementer`), and the framework resumes the same `JobInstance`,
skipping steps that already completed and resuming failed/stopped ones from
their last checkpoint. Concretely:

- `personStep` is restartable "for free" because `StaxEventItemReader`
  persists its read position in the step's `ExecutionContext`, and
  `JdbcBatchItemWriter` only commits what it actually wrote — already-written
  rows aren't reprocessed.
- `validateInputStep` and the tasklet steps are idempotent no-ops to rerun
  (checking a file exists, querying a table), so re-running them on restart
  is harmless.

**Caveat for this demo**: the job repository lives in an in-memory H2
database (`jdbc:h2:mem:batchdb`), which is wiped whenever the JVM exits.
That's fine for demonstrating the STOPPED flow *within one run* (the job
naturally re-enters via `stopAndRestart` semantics if you relaunch the batch
job programmatically within the same process, e.g. via `JobOperator`), but
if you kill the process entirely, the job repository's memory of "what
already ran" is gone too. **In production, always point
`spring.datasource.url` at a real, persistent database** (Postgres, MySQL,
etc.) if you need jobs to survive and resume across process restarts.

## Running against a real, persistent database

The in-memory H2 setup is fine for the demo, but a *real* test of restart
behavior means surviving an actual process restart - which requires a
persistent database. Copy `application-postgres.yml.example` to
`application-postgres.yml`, fill in your connection details, and follow the
one-time setup comments at the top of that file before the first run.

Two mistakes are easy to make here and both actively break restart, so
they're worth calling out even though the config above already avoids them:

- **`spring.batch.jdbc.initialize-schema: always`** re-runs Spring Batch's
  own schema scripts - which `DROP` and recreate the metadata tables - on
  *every* application startup. Against the demo's in-memory H2 that's
  harmless (the whole database vanishes on JVM exit anyway), but against a
  persistent database it erases the framework's entire memory of previous
  job executions before it even gets a chance to offer you a restart. Use
  the default (`embedded`, which safely no-ops for a real DB) or `never`,
  and apply the Batch schema once yourself (see the profile file's comments).
- **A destructive `schema.sql`** (e.g. `DROP TABLE` before `CREATE TABLE`)
  run with `spring.sql.init.mode: always` against a persistent DB will
  silently discard already-committed `person` rows on every restart, even
  though Spring Batch's job repository still believes those rows exist and
  won't re-read them from the file. This project's `schema.sql` is
  deliberately `CREATE TABLE IF NOT EXISTS` with no `DROP`, for exactly
  this reason.

In a real project, prefer Flyway or Liquibase over hand-run/auto-init SQL
scripts entirely - schema changes become versioned and repeatable, and
you can't accidentally re-run a destructive script against production data.

**Schema evolution note**: `schema.sql` uses `CREATE TABLE IF NOT EXISTS`,
which is a no-op if the table already exists - so if you already ran this
project against a persistent database *before* the `department` column was
added, re-running `schema.sql` won't retroactively add it. You'd need
`ALTER TABLE person ADD COLUMN department VARCHAR(100);` (or, better, a
proper Flyway/Liquibase migration) against that existing database. The demo's
in-memory H2 is unaffected since it starts fresh every run.

### The ExitStatus wildcard gotcha (fixed)

An earlier version of `BatchConfig`'s job flow had:

```kotlin
.from(personStep).on("*").to(salarySummaryStep)
```

with no explicit transition for a `FAILED` exit status. `"*"` is a genuine
wildcard - it matches *everything* not otherwise handled, including
`FAILED`. So when `personStep` failed (e.g. `person` table missing), the
flow didn't cleanly end the job at that point; it tried to continue into
`salarySummaryStep` anyway. Because any failed step in a job forces the
overall `BatchStatus` to `FAILED` regardless of whether the flow continued
past it, but the flow *did* try to continue, `personStep`'s own
`StepExecution` ended up `ABANDONED` rather than a clean `FAILED` - and that
mismatch is what broke restart, since the framework's bookkeeping no longer
matched a normal "step failed, job failed, resume from here" shape.

The fix is the standard Spring Batch pattern (it's literally in the
reference docs for this exact reason): handle `FAILED` explicitly, before
the wildcard:

```kotlin
.on(ExitStatus.FAILED.exitCode).fail()
```

Now a failed `personStep` ends the job cleanly and restartably; only a
genuinely clean `COMPLETED` falls through to the `"*"` transition.

### Two StaxEventItemWriter gotchas (fixed)

Wiring `exportItPersonsStep`'s XML output surfaced two Spring/Spring Batch
traps worth knowing about generally, not just for this project:

- **`StaxEventItemWriterBuilder.resource(...)` needs `WritableResource`, not
  `Resource`.** Most Spring Batch item readers/writers accept the plain
  `Resource` interface, but writers that need to open a stream for writing
  require the narrower `WritableResource`. `itPersonItemWriter`'s `@Value`
  parameter is typed as `WritableResource` directly - Spring's `ResourceEditor`
  (registered for `Resource`) is still found via assignability when the
  target type is a subtype, so `file:...` paths resolve correctly. A
  `classpath:...` path would fail here, which is intentional: classpath
  resources aren't writable, and `app.output.resource` must always be a
  `file:` location.
- **`@Bean`-declared `ItemStream`s get double-closed.** Any reader/writer
  that implements `ItemStream` (like `StaxEventItemReader`,
  `StaxEventItemWriter`, `JdbcCursorItemReader`) exposes a public `close()`
  method. When such a component is declared as its own `@Bean`, Spring's
  container *also* auto-detects that `close()` method and invokes it again
  at `ApplicationContext` shutdown - but Spring Batch's own step lifecycle
  already called `close()` once at the end of the step, which resets
  internal state. The second, redundant close then throws
  (`StaxEventItemWriter` specifically NPEs trying to flush an
  already-nulled `Writer`). Every `@Bean`-declared `ItemStream` in this
  project (`personItemReader`, `itPersonItemReader`, `itPersonItemWriter`)
  uses `@Bean(destroyMethod = "")` to opt out of that auto-inference -
  Spring Batch's own reference docs call this out as required whenever you
  expose an `ItemStream` as a plain bean rather than through `@StepScope`.

## Other best practices baked in

- **`JobParametersValidator`** (`PersonSalaryJobParametersValidator`) — fails
  before a `JobExecution` is even created if launch parameters are invalid,
  rather than discovering the problem mid-run.
- **Skip-ratio circuit breaker vs. hard `skipLimit`** — `skipLimit(20)` is a
  blunt ceiling that turns the whole job `FAILED` once exceeded. The ratio
  check in `PersonChunkListener` catches "something's structurally wrong
  with this file" much earlier and ends the job in the more informative,
  restartable `STOPPED` state instead.
- **ExitStatus-driven conditional flow** — `notifyOnSkipsStep` only runs for
  a `COMPLETED WITH SKIPS` exit code. This is the actual reason to customize
  `ExitStatus` in real systems: not just nicer logging, but *which steps run
  next*.
- **Fail-fast pre-check step** — `validateInputStep` catches a missing/empty
  file before the (relatively expensive) chunk step starts.
- **Real `JdbcBatchItemWriter`** instead of a hand-rolled writer — batches
  statements correctly and is a known-restart-safe building block.
- **Externalized tunables** (`app.input.resource`,
  `app.batch.skip-ratio-threshold`) instead of hardcoded values — lets you
  point at a different file or tune the circuit breaker without touching code.
- **In-memory resources in tests, not real files** — `ValidateInputFileTaskletTest`
  and `PersonXmlReaderTest` never touch `src/main/resources/input/persons.xml`
  or any temp file on disk. They use `ByteArrayResource` (Spring's `Resource`
  equivalent of wrapping bytes in a `ByteArrayInputStream`) and, for the
  "file doesn't exist" case, a mocked `Resource` — the same principle as
  using `ByteArrayInputStream`/Jimfs for raw `InputStream`-based code, just
  applied to Spring's `Resource` abstraction.
- **Central `ExitCodes` object** — the code that *sets* a custom exit code
  (`PersonStepListener`) and the code that *branches on* it (`BatchConfig`,
  `JobCompletionListener`) both reference the same constant, so they can't
  silently drift apart.

## Project layout

```
build.gradle.kts
settings.gradle.kts
src/main/kotlin/com/example/batch/
├── BatchApplication.kt
├── ExitCodes.kt                       Shared custom exit-code constants
├── model/Person.kt
├── exception/InvalidSalaryException.kt
├── processor/PersonProcessor.kt
├── tasklet/
│   ├── ValidateInputFileTasklet.kt    Fail-fast precondition check
│   ├── SalarySummaryTasklet.kt        Aggregation - the actual fix requested
│   └── NotifyOnSkipsTasklet.kt        ExitStatus-driven conditional step
├── validation/PersonSalaryJobParametersValidator.kt
├── listener/
│   ├── JobCompletionListener.kt       Pure observer: logs + enriches ExitStatus
│   ├── PersonStepListener.kt          Step ExitStatus override (bug fixed)
│   ├── PersonChunkListener.kt         Skip-ratio circuit breaker
│   ├── PersonItemReadListener.kt
│   ├── PersonItemProcessListener.kt
│   ├── PersonItemWriteListener.kt
│   └── PersonSkipListener.kt
└── config/BatchConfig.kt              Steps, JdbcBatchItemWriter, job flow

src/main/resources/
├── application.yml
├── application-postgres.yml.example   Copy to application-postgres.yml to test against a real DB
├── schema.sql                         `person` table (H2, auto-run for the demo)
├── schema-postgresql.sql.example      Same table, Postgres syntax - apply manually once
└── input/
    ├── persons.xml                    Default: 1 invalid record out of 8
    └── persons-high-invalid-rate.xml  Demonstrates the STOPPED path

src/test/kotlin/com/example/batch/
├── PersonSalaryJobTest.kt
├── tasklet/ValidateInputFileTaskletTest.kt
└── config/PersonXmlReaderTest.kt
```

## What you'll see in the logs (default run)

- `READ ->`, `PROC ->`, `WRITE ->` per item; a `SKIP -> ... PROCESS: ... Carla Diaz` line.
- `>> STEP FINISHED: personStep | status=COMPLETED ... skipped=1 ...` then
  `>> STEP overriding ExitStatus -> COMPLETED WITH SKIPS`.
- `ALERT -> personStep completed with 1 skipped record(s) ...` from notifyOnSkipsStep.
- `SUMMARY -> persons written=7 totalSalary=508450` from salarySummaryStep.
- `READ ->`/`WRITE ->` again from exportItPersonsStep, then
  `>> STEP FINISHED: exportItPersonsStep | status=COMPLETED read=4 written=4 ...`
  — the 4 staged IT-department persons (Carla was IT too, but skipped earlier
  and never staged).
- Final `JOB FINISHED` block: `BatchStatus: COMPLETED`, `ExitStatus: COMPLETED WITH SKIPS`,
  followed by the salary summary read back from the Job ExecutionContext.

After a run, `output/person_it_only.xml` contains the 4 IT-department persons
(Alice Johnson, David Lee, Frank Miller, Henry Adams) in the same
`<persons><person>...</person></persons>` shape as the input file.

Run with `--app.input.resource=classpath:input/persons-high-invalid-rate.xml`
to instead see the circuit breaker fire, the job end as `BatchStatus: STOPPED`
/ `ExitStatus: STOPPED`, and `salarySummaryStep` never run.
