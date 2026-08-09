package com.example.batch.tasklet

import org.slf4j.LoggerFactory
import org.springframework.batch.core.StepContribution
import org.springframework.batch.core.scope.context.ChunkContext
import org.springframework.batch.core.step.tasklet.Tasklet
import org.springframework.batch.repeat.RepeatStatus
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.core.io.Resource
import org.springframework.stereotype.Component

/**
 * Best practice: validate preconditions in a cheap up-front Tasklet step
 * instead of letting the expensive chunk-oriented step fail midway through
 * (or worse, silently read zero records). Fails fast with a clear message,
 * which also becomes the job's FAILED ExitStatus description.
 *
 * Consumes the SAME `inputResource` @JobScope bean that personItemReader
 * uses (see BatchConfig), rather than independently re-resolving
 * app.input.resource itself - one shared, per-job-execution source of
 * truth for "what file are we processing this run", instead of two beans
 * that could in principle disagree. `inputResource` is a scoped-proxy, so
 * storing a reference to it here in a constructor-injected field is safe:
 * each call transparently resolves to the correct target for whichever Job
 * execution is currently active.
 */
@Component
class ValidateInputFileTasklet(
    @Qualifier("inputResource") private val inputResource: Resource
) : Tasklet {

    private val log = LoggerFactory.getLogger(ValidateInputFileTasklet::class.java)

    override fun execute(contribution: StepContribution, chunkContext: ChunkContext): RepeatStatus {
        log.info("Validating input file before starting personStep: {}", inputResource)

        check(inputResource.exists()) { "Input file not found: $inputResource" }
        check(inputResource.contentLength() > 0) { "Input file is empty: $inputResource" }

        log.info("Input file OK: {} ({} bytes)", inputResource.filename, inputResource.contentLength())
        return RepeatStatus.FINISHED
    }
}
