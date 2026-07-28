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
    fun `job completes with skips and produces a salary summary`() {
        val jobExecution = jobLauncherTestUtils.launchJob()

        assertThat(jobExecution.exitStatus.exitCode).isEqualTo(ExitCodes.COMPLETED_WITH_SKIPS)

        val personStepExecution = jobExecution.stepExecutions.first { it.stepName == "personStep" }
        assertThat(personStepExecution.skipCount).isEqualTo(1)   // Carla Diaz (negative salary)
        assertThat(personStepExecution.readCount).isEqualTo(8)   // all persons in the XML
        assertThat(personStepExecution.writeCount).isEqualTo(7)  // 8 - 1 skipped

        // notifyOnSkipsStep and salarySummaryStep should both have run, in that order.
        val ranSteps = jobExecution.stepExecutions.map { it.stepName }
        assertThat(ranSteps).containsSequence("notifyOnSkipsStep", "salarySummaryStep")
    }
}
