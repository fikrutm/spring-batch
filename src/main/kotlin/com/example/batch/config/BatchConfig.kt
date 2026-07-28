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
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.io.Resource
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
     * `destroyMethod = ""` disables Spring's automatic destroy-method
     * inference. Without it, the container detects StaxEventItemReader's
     * public `close()` method and invokes it again at ApplicationContext
     * shutdown - but Spring Batch's own step lifecycle already called
     * `close()` once at the end of personStep, which resets internal state.
     * The second, redundant close then throws. Any `@Bean`-declared
     * ItemStream (reader or writer) needs this - see itPersonItemReader and
     * itPersonItemWriter below for the same fix.
     */
    @Bean(destroyMethod = "")
    fun personItemReader(
        @Value("\${app.input.resource:classpath:input/persons.xml}") inputResource: Resource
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
    @Bean(destroyMethod = "")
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

    @Bean(destroyMethod = "")
    fun itPersonItemWriter(
        @Value("\${app.output.resource:file:output/person_it_only.xml}") outputResource: WritableResource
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
        jobParametersValidator: PersonSalaryJobParametersValidator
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
