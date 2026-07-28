package com.example.batch.listener

import com.example.batch.ExitCodes
import org.slf4j.LoggerFactory
import org.springframework.batch.core.BatchStatus
import org.springframework.batch.core.ExitStatus
import org.springframework.batch.core.StepExecution
import org.springframework.batch.core.StepExecutionListener
import org.springframework.stereotype.Component

/**
 * Step-level listener. Demonstrates beforeStep/afterStep and shows how a
 * Step can report a different ExitStatus than a bare "COMPLETED" would
 * suggest - "COMPLETED WITH SKIPS" whenever any item was skipped.
 *
 * IMPORTANT: the override only applies when BatchStatus is actually
 * COMPLETED. A step that was STOPPED (e.g. by the skip-ratio circuit
 * breaker in PersonChunkListener) or FAILED will also have skipCount > 0,
 * but must keep its real ExitStatus (STOPPED/FAILED) - restart depends on
 * that being accurate. Relabeling a stopped/failed step as "completed with
 * skips" would both lie to monitoring and could confuse the job flow's
 * `.on(...)` transitions in BatchConfig.
 */
@Component
class PersonStepListener : StepExecutionListener {

    private val log = LoggerFactory.getLogger(PersonStepListener::class.java)

    override fun beforeStep(stepExecution: StepExecution) {
        log.info(">> STEP STARTING: {}", stepExecution.stepName)
    }

    override fun afterStep(stepExecution: StepExecution): ExitStatus {
        log.info(
            ">> STEP FINISHED: {} | status={} read={} written={} skipped={} filtered={} commits={} rollbacks={}",
            stepExecution.stepName,
            stepExecution.status,
            stepExecution.readCount,
            stepExecution.writeCount,
            stepExecution.skipCount,
            stepExecution.filterCount,
            stepExecution.commitCount,
            stepExecution.rollbackCount
        )

        if (stepExecution.status == BatchStatus.COMPLETED && stepExecution.skipCount > 0) {
            val custom = ExitStatus(
                ExitCodes.COMPLETED_WITH_SKIPS,
                "${stepExecution.skipCount} item(s) skipped during this step"
            )
            log.info(">> STEP overriding ExitStatus -> {}", custom.exitCode)
            return custom
        }

        // STOPPED, FAILED, or a clean COMPLETED with no skips: keep the
        // framework's own ExitStatus untouched.
        return stepExecution.exitStatus
    }
}
