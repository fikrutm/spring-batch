package com.example.batch.listener

import org.slf4j.LoggerFactory
import org.springframework.batch.core.ChunkListener
import org.springframework.batch.core.scope.context.ChunkContext
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component

/**
 * Fires before/after every chunk (i.e. around every transactional commit),
 * plus on chunk-level rollback.
 *
 * Also implements a "circuit breaker": if the cumulative skip ratio for the
 * step exceeds a configurable threshold, it requests a graceful stop via
 * StepExecution.setTerminateOnly() instead of either (a) silently finishing
 * with an unacceptable proportion of bad data, or (b) waiting to blow past
 * the hard skipLimit into a FAILED job. The framework checks this flag at
 * the next chunk boundary, throws a JobInterruptedException, and marks the
 * step/job BatchStatus/ExitStatus as STOPPED - already-committed chunks stay
 * committed, and StaxEventItemReader persists its read position in the
 * ExecutionContext, so relaunching the job with the *same* JobParameters
 * (see BatchConfig's job flow: `.on("STOPPED").stopAndRestart(personStep)`)
 * resumes right after the last successful chunk instead of starting over.
 */
@Component
class PersonChunkListener(
    @Value("\${app.batch.skip-ratio-threshold:0.5}") private val maxSkipRatio: Double
) : ChunkListener {

    private val log = LoggerFactory.getLogger(PersonChunkListener::class.java)

    override fun beforeChunk(context: ChunkContext) {
        log.debug("---- chunk starting (step={}) ----", context.stepContext.stepName)
    }

    override fun afterChunk(context: ChunkContext) {
        val stepExecution = context.stepContext.stepExecution
        log.debug("---- chunk committed (step={}) ----", context.stepContext.stepName)

        if (stepExecution.readCount > 0 && !stepExecution.isTerminateOnly) {
            val ratio = stepExecution.skipCount.toDouble() / stepExecution.readCount
            if (ratio > maxSkipRatio) {
                log.error(
                    "---- skip ratio {}% exceeds threshold {}% (skipped={}, read={}) " +
                        "-> requesting graceful stop; relaunch with the same job parameters to resume ----",
                    (ratio * 100).toInt(),
                    (maxSkipRatio * 100).toInt(),
                    stepExecution.skipCount,
                    stepExecution.readCount
                )
                stepExecution.setTerminateOnly()
            }
        }
    }

    override fun afterChunkError(context: ChunkContext) {
        log.warn("---- chunk ROLLED BACK (step={}) ----", context.stepContext.stepName)
    }
}
