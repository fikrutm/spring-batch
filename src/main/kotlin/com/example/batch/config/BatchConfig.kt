package com.example.batch.config

import com.example.batch.ExitCodes
import com.example.batch.exception.InvalidSalaryException
import com.example.batch.listener.JobCompletionListener
import com.example.batch.listener.PersonChunkListener
import com.example.batch.listener.PersonItemProcessListener
import com.example.batch.listener.PersonItemReadListener
import com.example.batch.listener.PersonItemWriteListener
import com.example.batch.listener.PersonSkipListener
import com.example.batch.listener.PersonStepListener
import com.example.batch.model.Person
import com.example.batch.processor.PersonProcessor
import com.example.batch.tasklet.NotifyOnSkipsTasklet
import com.example.batch.tasklet.SalarySummaryTasklet
import com.example.batch.tasklet.ValidateInputFileTasklet
import com.example.batch.validation.PersonSalaryJobParametersValidator
import org.springframework.batch.core.ExitStatus
import org.springframework.batch.core.Job
import org.springframework.batch.core.Step
import org.springframework.batch.core.configuration.annotation.JobScope
import org.springframework.batch.core.configuration.annotation.StepScope
import org.springframework.batch.core.job.CompositeJobParametersValidator
import org.springframework.batch.core.job.DefaultJobParametersValidator
import org.springframework.batch.core.job.builder.JobBuilder
import org.springframework.batch.core.repository.JobRepository
import org.springframework.batch.core.step.builder.StepBuilder
import org.springframework.batch.item.database.JdbcBatchItemWriter
import org.springframework.batch.item.database.JdbcCursorItemReader
import org.springframework.batch.item.database.builder.JdbcBatchItemWriterBuilder
import org.springframework.batch.item.database.builder.JdbcCursorItemReaderBuilder
import org.springframework.batch.item.xml.StaxEventItemReader
import org.springframework.batch.item.xml.StaxEventItemWriter
import org.springframework.batch.item.xml.builder.StaxEventItemReaderBuilder
import org.springframework.batch.item.xml.builder.StaxEventItemWriterBuilder
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.io.Resource
import org.springframework.core.io.ResourceLoader
import org.springframework.core.io.WritableResource
import org.springframework.jdbc.core.RowMapper
import org.springframework.oxm.jaxb.Jaxb2Marshaller
import org.springframework.transaction.PlatformTransactionManager
import javax.sql.DataSource

@Configuration
class BatchConfig {

    companion object {
        private const val CHUNK_SIZE = 3
        private const val SKIP_LIMIT = 20
    }

    // ---------------------------------------------------------------------
    // Shared, per-JOB-EXECUTION resources. @JobScope: resolved once per Job
    // execution (not per Step), and shared by every Step in that execution -
    // exactly what's needed here, since both validateInputStep's tasklet and
    // personStep's reader must agree on the SAME input file for a given run.
    //
    // Each prefers an actual Spring Batch JobParameter (late-bound - only
    // resolvable once a JobExecution exists, which is why this can't be a
    // plain eager singleton) over the environment-property default. See
    // PersonSalaryJobParametersValidator / the composite validator below for
    // how "inputFile"/"outputFile" are validated as OPTIONAL parameters.
    // ---------------------------------------------------------------------
    @Bean
    @JobScope
    fun inputResource(
        @Value("#{jobParameters['inputFile']}") jobParamInputFile: String?,
        @Value("\${app.input.resource:classpath:input/persons.xml}") defaultInputResource: Resource,
        resourceLoader: ResourceLoader
    ): Resource {
        return if (!jobParamInputFile.isNullOrBlank()) {
            resourceLoader.getResource(jobParamInputFile)
        } else {
            defaultInputResource
        }
    }

    @Bean
    @JobScope
    fun outputResource(
        @Value("#{jobParameters['outputFile']}") jobParamOutputFile: String?,
        @Value("\${app.output.resource:file:output/person_it_only.xml}") defaultOutputResource: WritableResource,
        resourceLoader: ResourceLoader
    ): WritableResource {
        if (jobParamOutputFile.isNullOrBlank()) {
            return defaultOutputResource
        }
        // PersonSalaryJobParametersValidator already rejects a non-"file:" outputFile
        // before the job even starts, so this cast is safe by the time we get here.
        return resourceLoader.getResource(jobParamOutputFile) as WritableResource
    }

    // ---------------------------------------------------------------------
    // Step 1: fail fast if the input file is missing/empty, before the
    // (comparatively expensive) chunk step ever starts.
    // ---------------------------------------------------------------------
    @Bean
    fun validateInputStep(
        jobRepository: JobRepository,
        transactionManager: PlatformTransactionManager,
        validateInputFileTasklet: ValidateInputFileTasklet
    ): Step {
        return StepBuilder("validateInputStep", jobRepository)
            .tasklet(validateInputFileTasklet, transactionManager)
            .build()
    }

    // ---------------------------------------------------------------------
    // Step 2: the main chunk-oriented read/validate/write step.
    // ---------------------------------------------------------------------
    /**
     * `@StepScope` (not just `destroyMethod = ""`) is the textbook-correct
     * fix here: it gives every Step execution attempt a FRESH
     * StaxEventItemReader instance instead of one shared singleton. That
     * matters independently of JobParameters: on a genuine restart, Spring
     * Batch creates a new StepExecution and needs a reader whose internal
     * state hasn't already been consumed/closed by a previous attempt, so it
     * can be correctly re-seeded from the persisted ExecutionContext (read
     * count, etc). `destroyMethod = ""` is still needed alongside it: the
     * scoped-proxy bean registered under this name is itself a container
     * singleton, and would otherwise be double-closed at shutdown the same
     * way the unscoped version was.
     */
    @Bean(destroyMethod = "")
    @StepScope
    fun personItemReader(
        @Qualifier("inputResource") inputResource: Resource
    ): StaxEventItemReader<Person> {
        val marshaller = Jaxb2Marshaller().apply {
            setClassesToBeBound(Person::class.java)
        }

        return StaxEventItemReaderBuilder<Person>()
            .name("personItemReader")
            .resource(inputResource)
            .addFragmentRootElements("person")
            .unmarshaller(marshaller)
            .build()
    }

    /**
     * Real, idiomatic writer (JdbcBatchItemWriter) persisting valid rows to
     * the `person` table (see schema.sql) - replaces the earlier
     * hand-rolled writer + singleton aggregator. This also makes the step
     * genuinely restart-safe: already-committed rows stay committed, and
     * SalarySummaryTasklet re-derives the total from this table rather than
     * from fragile in-memory state.
     *
     * Deliberately NOT @StepScope: JdbcBatchItemWriter doesn't implement
     * ItemStream and holds no per-execution state beyond the shared,
     * thread-safe DataSource - a single container-managed singleton is
     * correct and simpler.
     */
    @Bean
    fun personItemWriter(dataSource: DataSource): JdbcBatchItemWriter<Person> {
        return JdbcBatchItemWriterBuilder<Person>()
            .dataSource(dataSource)
            .sql("INSERT INTO person (name, salary, department) VALUES (:name, :salary, :department)")
            .beanMapped()
            .build()
    }

    @Bean
    fun personStep(
        jobRepository: JobRepository,
        transactionManager: PlatformTransactionManager,
        personItemReader: StaxEventItemReader<Person>,
        personProcessor: PersonProcessor,
        personItemWriter: JdbcBatchItemWriter<Person>,
        stepListener: PersonStepListener,
        chunkListener: PersonChunkListener,
        readListener: PersonItemReadListener,
        processListener: PersonItemProcessListener,
        writeListener: PersonItemWriteListener,
        skipListener: PersonSkipListener
    ): Step {
        return StepBuilder("personStep", jobRepository)
            .chunk<Person, Person>(CHUNK_SIZE, transactionManager)
            .reader(personItemReader)
            .processor(personProcessor)
            .writer(personItemWriter)
            // Fault tolerance: invalid records are skipped instead of failing the whole job.
            // The skip limit is a hard ceiling; PersonChunkListener's ratio-based circuit
            // breaker is what actually stops the job gracefully well before this is reached.
            .faultTolerant()
            .skip(InvalidSalaryException::class.java)
            .skipLimit(SKIP_LIMIT)
            .listener(stepListener)
            .listener(chunkListener)
            .listener(readListener)
            .listener(processListener)
            .listener(writeListener)
            .listener(skipListener)
            .build()
    }

    // ---------------------------------------------------------------------
    // Step 3 (conditional): only reached when personStep's ExitStatus is
    // "COMPLETED WITH SKIPS" - see the job flow below.
    // ---------------------------------------------------------------------
    @Bean
    fun notifyOnSkipsStep(
        jobRepository: JobRepository,
        transactionManager: PlatformTransactionManager,
        notifyOnSkipsTasklet: NotifyOnSkipsTasklet
    ): Step {
        return StepBuilder("notifyOnSkipsStep", jobRepository)
            .tasklet(notifyOnSkipsTasklet, transactionManager)
            .build()
    }

    // ---------------------------------------------------------------------
    // Step 4: aggregation, as a Tasklet - the actual fix requested. Only
    // reached if personStep genuinely completed (with or without skips),
    // never after a STOPPED or FAILED personStep.
    // ---------------------------------------------------------------------
    @Bean
    fun salarySummaryStep(
        jobRepository: JobRepository,
        transactionManager: PlatformTransactionManager,
        salarySummaryTasklet: SalarySummaryTasklet
    ): Step {
        return StepBuilder("salarySummaryStep", jobRepository)
            .tasklet(salarySummaryTasklet, transactionManager)
            .build()
    }

    // ---------------------------------------------------------------------
    // Step 5: read IT-department persons back out of the `person` table and
    // write them to person_it_only.xml. Runs after salarySummaryStep, so it
    // only ever sees a fully staged table (personStep genuinely completed).
    // ---------------------------------------------------------------------
    /**
     * @StepScope for the same reason as personItemReader: JdbcCursorItemReader
     * holds a live, open ResultSet cursor as internal state, which must not be
     * shared/reused across separate step execution attempts.
     */
    @Bean(destroyMethod = "")
    @StepScope
    fun itPersonItemReader(dataSource: DataSource): JdbcCursorItemReader<Person> {
        val rowMapper = RowMapper<Person> { rs, _ ->
            Person(
                name = rs.getString("name"),
                salary = rs.getBigDecimal("salary"),
                department = rs.getString("department")
            )
        }

        return JdbcCursorItemReaderBuilder<Person>()
            .name("itPersonItemReader")
            .dataSource(dataSource)
            // "IT" is a fixed literal, not user input, so inlining it is safe here.
            .sql("SELECT name, salary, department FROM person WHERE department = 'IT' ORDER BY id")
            .rowMapper(rowMapper)
            .build()
    }

    /**
     * @StepScope for the same reason as personItemReader: StaxEventItemWriter
     * holds an open file handle as internal state.
     */
    @Bean(destroyMethod = "")
    @StepScope
    fun itPersonItemWriter(
        @Qualifier("outputResource") outputResource: WritableResource
    ): StaxEventItemWriter<Person> {
        val marshaller = Jaxb2Marshaller().apply {
            setClassesToBeBound(Person::class.java)
        }

        // StaxEventItemWriter creates the output file itself but not its parent
        // directory - create it up front so a fresh checkout doesn't fail on a
        // missing `output/` folder.
        outputResource.file.parentFile?.mkdirs()

        return StaxEventItemWriterBuilder<Person>()
            .name("itPersonItemWriter")
            .resource(outputResource)
            .marshaller(marshaller)
            .rootTagName("persons")
            .overwriteOutput(true)
            .build()
    }

    @Bean
    fun exportItPersonsStep(
        jobRepository: JobRepository,
        transactionManager: PlatformTransactionManager,
        itPersonItemReader: JdbcCursorItemReader<Person>,
        itPersonItemWriter: StaxEventItemWriter<Person>,
        stepListener: PersonStepListener,
        readListener: PersonItemReadListener,
        writeListener: PersonItemWriteListener
    ): Step {
        return StepBuilder("exportItPersonsStep", jobRepository)
            .chunk<Person, Person>(CHUNK_SIZE, transactionManager)
            .reader(itPersonItemReader)
            .writer(itPersonItemWriter)
            .listener(stepListener)
            .listener(readListener)
            .listener(writeListener)
            .build()
    }

    // ---------------------------------------------------------------------
    // Job parameter validation: two layers, run in order.
    //  1) DefaultJobParametersValidator - structural: are the RIGHT keys
    //     present/absent? requiredKeys=[] means the job runs fine with zero
    //     parameters (using the classpath:/file: defaults). optionalKeys
    //     turns this into an ALLOW-LIST: any OTHER key - e.g. a typo like
    //     --inptFile=... on the command line - fails validation immediately
    //     instead of being silently ignored. Silently-ignored typos are the
    //     classic footgun with optional, late-bound JobParameters.
    //  2) PersonSalaryJobParametersValidator - semantic: if inputFile/
    //     outputFile ARE present, are their VALUES sensible (non-blank,
    //     correct resource prefix)? See that class for more detail.
    // ---------------------------------------------------------------------
    @Bean
    fun jobParametersValidator(customValidator: PersonSalaryJobParametersValidator): CompositeJobParametersValidator {
        val allowListValidator = DefaultJobParametersValidator(
            arrayOf<String>(),                    // requiredKeys: none
            arrayOf("inputFile", "outputFile")    // optionalKeys: the only two extra keys allowed
        ).apply { afterPropertiesSet() }

        return CompositeJobParametersValidator().apply {
            setValidators(listOf(allowListValidator, customValidator))
            // Spring also calls this automatically since this bean implements
            // InitializingBean, but calling it here fails fast if the
            // validator list is ever misconfigured, rather than only at first use.
            afterPropertiesSet()
        }
    }

    // ---------------------------------------------------------------------
    // Job: conditional flow driven by ExitStatus, plus a JobParametersValidator
    // and an explicit, restart-aware STOPPED transition.
    // ---------------------------------------------------------------------
    @Bean
    fun personSalaryJob(
        jobRepository: JobRepository,
        validateInputStep: Step,
        personStep: Step,
        notifyOnSkipsStep: Step,
        salarySummaryStep: Step,
        exportItPersonsStep: Step,
        jobCompletionListener: JobCompletionListener,
        jobParametersValidator: CompositeJobParametersValidator
    ): Job {
        return JobBuilder("personSalaryJob", jobRepository)
            .validator(jobParametersValidator)
            .listener(jobCompletionListener)
            .start(validateInputStep)
            .next(personStep)
                // IMPORTANT: "*" below is a genuine wildcard - it matches every exit
                // code not otherwise handled, INCLUDING "FAILED". Without this explicit
                // transition, a failed personStep would fall through to "*" and the flow
                // would try to continue into salarySummaryStep instead of ending the job.
                // Spring Batch's own reference docs show this exact pattern for exactly
                // this reason. Getting it wrong is what produced the ABANDONED/FAILED
                // status mismatch and broke restart: the step never got a chance to end
                // the job cleanly at the point of failure.
                .on(ExitStatus.FAILED.exitCode).fail()
                // Circuit-breaker stop (PersonChunkListener): end the job as STOPPED,
                // and record personStep as the step to resume from on restart.
                .from(personStep).on(ExitStatus.STOPPED.exitCode).stopAndRestart(personStep)
            // COMPLETED WITH SKIPS: alert, then still produce the summary.
            .from(personStep).on(ExitCodes.COMPLETED_WITH_SKIPS).to(notifyOnSkipsStep).next(salarySummaryStep)
            // Only a genuinely clean COMPLETED (no skips) reaches this wildcard now.
            .from(personStep).on("*").to(salarySummaryStep)
            // Both paths above converge at salarySummaryStep; export runs after it either way.
            .from(salarySummaryStep).on("*").to(exportItPersonsStep)
            .end()
            .build()
    }
}
