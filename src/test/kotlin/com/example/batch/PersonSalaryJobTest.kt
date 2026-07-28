package com.example.batch

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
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
        val jobExecution = jobLauncherTestUtils.launchJob()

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
}
