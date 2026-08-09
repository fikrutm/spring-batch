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
  uses `@Bean(destroyMethod = "")` **alongside** `@StepScope` to opt out of
  that auto-inference - see the next section for why `@StepScope` alone
  doesn't make this unnecessary.

## @JobScope and @StepScope

Every reader/writer/tasklet bean in `BatchConfig` now carries a deliberate,
justified scope - `@JobScope`, `@StepScope`, or (just as deliberately)
neither. The rule of thumb used throughout:

| Scope | Use when... | In this project |
|---|---|---|
| *(none - singleton)* | The bean is stateless, or its only state is a shared, thread-safe resource (a `DataSource`) | `personItemWriter`, `SalarySummaryTasklet`, `NotifyOnSkipsTasklet`, all the listeners |
| `@StepScope` | The bean implements `ItemStream` and holds per-execution-attempt state (an open file handle, a live DB cursor, a saved read position) | `personItemReader`, `itPersonItemReader`, `itPersonItemWriter` |
| `@JobScope` | The bean needs to resolve something once per Job execution (often from `JobParameters`, only knowable once the job has actually started) and share that single resolved value across *multiple* Steps | `inputResource`, `outputResource` |

**Why `@StepScope` is correct independently of JobParameters**: a plain
singleton `StaxEventItemReader` would be the *same Java object* across every
execution attempt of `personStep` for the life of the application. On a
genuine restart, Spring Batch creates a fresh `StepExecution` and expects a
reader whose internal state hasn't already been consumed or closed by the
previous (failed) attempt, so it can correctly re-seed itself from the
persisted `ExecutionContext`. `@StepScope` gives every execution attempt its
own fresh instance; a singleton can't.

**Why `@JobScope` (not `@StepScope`) for `inputResource`/`outputResource`**:
`validateInputStep`'s tasklet and `personStep`'s reader both need to agree on
the *same* resolved input file for a given job run - that's a per-job, not
per-step, concern. Job-scoping resolves it once and shares that single
instance across both steps, rather than each step independently re-resolving
it (and risking disagreement if the underlying property/parameter ever
changed mid-run, however unlikely).

**Why this needed `JobParameters` at all**: `@Value("${app.input.resource}")`
resolves from Spring's `Environment`, which is fully known at application
startup - a plain singleton bean can read it eagerly. `JobParameters`,
by contrast, are only known once a specific `JobExecution` has actually been
launched - they can't be resolved at application-startup time. That's the
whole reason `@JobScope`/`@StepScope` beans are built lazily via a proxy:
`inputResource`/`outputResource` need to defer their real creation until a
Job is actually running and its parameters are known, which a normal eager
singleton bean can't do.

## Optional vs required JobParameters

`inputFile` and `outputFile` are **optional** JobParameters: launch the job
with neither, and everything falls back to the `app.input.resource`/
`app.output.resource` properties. But "optional" doesn't mean "unvalidated" -
this project validates them in two distinct, composed layers, run in order
via `CompositeJobParametersValidator` (`BatchConfig.jobParametersValidator`):

1. **Structural** (`DefaultJobParametersValidator`, built into Spring Batch)
   — *are the right keys present/absent?*
   ```kotlin
   DefaultJobParametersValidator(
       arrayOf<String>(),                   // requiredKeys
       arrayOf("inputFile", "outputFile")   // optionalKeys
   )
   ```
   - `requiredKeys` is empty here: the job runs fine with zero parameters.
     If this job genuinely needed one (say, a mandatory `asOfDate` for a
     date-partitioned extract), it would go in `requiredKeys`, and
     `DefaultJobParametersValidator` throws `JobParametersInvalidException`
     immediately - before any step runs - if it's missing.
   - `optionalKeys`, once set to a non-null array, turns validation into an
     **allow-list**: any key that's neither required nor optional fails
     validation too. This is the easy-to-miss part: without setting
     `optionalKeys` at all, Spring Batch only ever checks that required keys
     are present - it happily accepts and silently ignores any other keys,
     including a typo like `--inptFile=...` on the command line. You'd get
     no error, no warning, and a job that quietly ran against the *default*
     input file instead of the one you meant to specify - a classic footgun
     with optional, late-bound parameters. Setting `optionalKeys` closes
     that gap: a typo now fails fast, loudly, before the job starts.

2. **Semantic** (`PersonSalaryJobParametersValidator`, this project's own) —
   *if a key IS present, is its value sensible?* Checks that `inputFile`
   isn't blank and starts with `classpath:` or `file:`; that `outputFile`
   isn't blank and starts with `file:` specifically (it must be writable,
   so a `classpath:` output would fail confusingly later, deep inside
   `StaxEventItemWriter`, if we let it through here). Absent is still fine
   for both - only a *supplied* value gets checked.

Keeping these as two separate, composed validators (rather than one big
validator doing both jobs) means each stays simple, and each is
independently unit-testable without a Spring context -
`PersonSalaryJobParametersValidatorTest` tests the semantic layer directly
against plain `JobParameters` objects.

**Try it**:
```bash
# Valid override - runs against the "many invalid records" sample instead.
./gradlew bootRun --args='--inputFile=classpath:input/persons-high-invalid-rate.xml'

# Typo - caught immediately by the allow-list layer, job never starts.
./gradlew bootRun --args='--inptFile=classpath:input/persons.xml'

# Bad value - caught by the semantic layer.
./gradlew bootRun --args='--outputFile=classpath:not-writable.xml'
```

One more distinction worth knowing: a `JobParameter` (`--inputFile=...`) and
a Spring property override (`--app.input.resource=...`) can both change what
file gets read, but they're not equivalent. `JobParameters` are part of a
`JobInstance`'s identity in Spring Batch's own job repository - launching
with a *different* `inputFile` value is, by Spring Batch's definition, a
different logical run, tracked and restartable independently. A property
override changes Spring's configuration but is invisible to Spring Batch's
own bookkeeping - it's the same `JobInstance` either way. Prefer
`JobParameters` when the input genuinely varies per run and you want that
run tracked as its own restartable unit of work; the property is more for
"this environment always processes a different file than that environment."

## Other best practices baked in

- **Composite, layered `JobParametersValidator`** — see "Optional vs required
  JobParameters" above for the full writeup; fails before a `JobExecution` is
  even created if launch parameters are invalid, rather than discovering the
  problem mid-run.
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
├── validation/PersonSalaryJobParametersValidator.kt   Semantic checks (see composite validator)
├── listener/
│   ├── JobCompletionListener.kt       Pure observer: logs + enriches ExitStatus
│   ├── PersonStepListener.kt          Step ExitStatus override (bug fixed)
│   ├── PersonChunkListener.kt         Skip-ratio circuit breaker
│   ├── PersonItemReadListener.kt
│   ├── PersonItemProcessListener.kt
│   ├── PersonItemWriteListener.kt
│   └── PersonSkipListener.kt
└── config/BatchConfig.kt              Steps, @JobScope/@StepScope beans, job flow, validator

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
├── config/PersonXmlReaderTest.kt
└── validation/PersonSalaryJobParametersValidatorTest.kt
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
