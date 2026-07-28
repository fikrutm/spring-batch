package com.example.batch.tasklet

import org.slf4j.LoggerFactory
import org.springframework.batch.core.StepContribution
import org.springframework.batch.core.scope.context.ChunkContext
import org.springframework.batch.core.step.tasklet.Tasklet
import org.springframework.batch.repeat.RepeatStatus
import org.springframework.stereotype.Component

/**
 * Only reached when BatchConfig's job flow routes here on personStep's
 * ExitStatus == "COMPLETED WITH SKIPS" - this is the real-world reason to
 * customize ExitStatus in the first place: not just for prettier logs, but
 * to drive *which steps run next*. In production this would page someone or
 * post to Slack; here it's a stand-in log line.
 */
@Component
class NotifyOnSkipsTasklet : Tasklet {

    private val log = LoggerFactory.getLogger(NotifyOnSkipsTasklet::class.java)

    override fun execute(contribution: StepContribution, chunkContext: ChunkContext): RepeatStatus {
        val personStepExecution = chunkContext.stepContext.stepExecution.jobExecution.stepExecutions
            .first { it.stepName == "personStep" }

        log.warn(
            "ALERT -> personStep completed with {} skipped record(s) out of {} read - " +
                "notifying downstream systems (stub)",
            personStepExecution.skipCount,
            personStepExecution.readCount
        )
        // Real implementation: send an email/Slack message, emit a metric, open a ticket, etc.

        return RepeatStatus.FINISHED
    }
}
