package com.example.batch.tasklet

import org.slf4j.LoggerFactory
import org.springframework.batch.core.StepContribution
import org.springframework.batch.core.scope.context.ChunkContext
import org.springframework.batch.core.step.tasklet.Tasklet
import org.springframework.batch.repeat.RepeatStatus
import org.springframework.beans.factory.annotation.Value
import org.springframework.core.io.Resource
import org.springframework.stereotype.Component

/**
 * Best practice: validate preconditions in a cheap up-front Tasklet step
 * instead of letting the expensive chunk-oriented step fail midway through
 * (or worse, silently read zero records). Fails fast with a clear message,
 * which also becomes the job's FAILED ExitStatus description.
 */
@Component
class ValidateInputFileTasklet(
    @Value("\${app.input.resource:classpath:input/persons.xml}") private val inputResource: Resource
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
