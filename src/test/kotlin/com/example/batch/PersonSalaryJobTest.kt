package com.example.batch

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.batch.core.JobParametersBuilder
import org.springframework.batch.test.JobLauncherTestUtils
import org.springframework.batch.test.context.SpringBatchTest
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest

@SpringBatchTest
@SpringBootTest(classes = [BatchApplication::class])
class PersonSalaryJobTest {

    @Autowired
    lateinit var jobLauncherTestUtils: JobLauncherTestUtils

    @Test
    fun `job stages all persons, sums salary, and exports IT-only persons`() {
        // Launched with explicitly empty JobParameters (rather than the no-arg
        // launchJob(), which adds its own uniqueness parameter to dodge
        // JobInstanceAlreadyCompleteException across repeated test runs) so this
        // test isn't coupled to JobLauncherTestUtils' internal behavior - and so
        // it also exercises the "zero parameters, both inputFile/outputFile
        // omitted, everything falls back to app.*.resource defaults" path that
        // the composite JobParametersValidator (allow-list + semantic checks)
        // must accept.
        val jobExecution = jobLauncherTestUtils.launchJob(JobParametersBuilder().toJobParameters())

        assertThat(jobExecution.exitStatus.exitCode).isEqualTo(ExitCodes.COMPLETED_WITH_SKIPS)

        val personStepExecution = jobExecution.stepExecutions.first { it.stepName == "personStep" }
        assertThat(personStepExecution.skipCount).isEqualTo(1)   // Carla Diaz (negative salary)
        assertThat(personStepExecution.readCount).isEqualTo(8)   // all persons in the XML
        assertThat(personStepExecution.writeCount).isEqualTo(7)  // 8 - 1 skipped

        // persons.xml has 5 IT-tagged persons (Alice, Carla, David, Frank, Henry);
        // Carla is skipped for an invalid salary and never staged, so only 4 IT
        // rows should make it into person_it_only.xml.
        val exportStepExecution = jobExecution.stepExecutions.first { it.stepName == "exportItPersonsStep" }
        assertThat(exportStepExecution.readCount).isEqualTo(4)
        assertThat(exportStepExecution.writeCount).isEqualTo(4)

        // All steps should have run, in this order.
        val ranSteps = jobExecution.stepExecutions.map { it.stepName }
        assertThat(ranSteps).containsSequence(
            "validateInputStep", "personStep", "notifyOnSkipsStep", "salarySummaryStep", "exportItPersonsStep"
        )
    }

    @Test
    fun `inputFile JobParameter overrides the default input file via the JobScope bean`() {
        val params = JobParametersBuilder()
            .addString("inputFile", "classpath:input/persons-high-invalid-rate.xml")
            .toJobParameters()

        val jobExecution = jobLauncherTestUtils.launchJob(params)

        // persons-high-invalid-rate.xml's first chunk is 3/3 invalid (100% skip
        // ratio), which exceeds the default 50% threshold - PersonChunkListener's
        // circuit breaker stops the job right there.
        assertThat(jobExecution.exitStatus.exitCode).isEqualTo("STOPPED")

        val personStepExecution = jobExecution.stepExecutions.first { it.stepName == "personStep" }
        assertThat(personStepExecution.readCount).isEqualTo(3)
        assertThat(personStepExecution.skipCount).isEqualTo(3)

        // The job stopped before ever reaching these steps.
        val ranSteps = jobExecution.stepExecutions.map { it.stepName }
        assertThat(ranSteps).doesNotContain("salarySummaryStep", "exportItPersonsStep")
    }
}
