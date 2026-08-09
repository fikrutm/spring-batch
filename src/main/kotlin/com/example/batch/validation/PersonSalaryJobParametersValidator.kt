package com.example.batch.validation

import org.springframework.batch.core.JobParameters
import org.springframework.batch.core.JobParametersInvalidException
import org.springframework.batch.core.JobParametersValidator
import org.springframework.stereotype.Component

/**
 * Semantic validation for this job's two OPTIONAL parameters, `inputFile`
 * and `outputFile` (see BatchConfig's `inputResource`/`outputResource`
 * @JobScope beans, which consume them).
 *
 * "Optional" means the job runs fine without either parameter - it falls
 * back to the `app.input.resource`/`app.output.resource` properties. But
 * "optional" does NOT mean "unvalidated": if a caller DOES supply one, it
 * should fail loudly and immediately (before any step runs) if the value
 * can't possibly work, rather than fail confusingly deep inside a
 * ResourceLoader or StaxEventItemWriter later on.
 *
 * This is deliberately kept separate from the structural allow-list check
 * in BatchConfig.jobParametersValidator (DefaultJobParametersValidator) -
 * that layer asks "are the right KEYS here", this layer asks "are the
 * VALUES sensible". Keeping them as two composed validators means each one
 * stays simple and independently testable.
 */
@Component
class PersonSalaryJobParametersValidator : JobParametersValidator {

    @Throws(JobParametersInvalidException::class)
    override fun validate(parameters: JobParameters?) {
        val params = parameters ?: return

        // inputFile may point at either a packaged sample (classpath:) or an
        // external file (file:) - both are legitimate for reading.
        validateResourceParameter(params, "inputFile", allowedPrefixes = listOf("classpath:", "file:"))

        // outputFile must be writable, so classpath: (read-only, packaged
        // inside the jar) is never valid here - only file:.
        validateResourceParameter(params, "outputFile", allowedPrefixes = listOf("file:"))
    }

    private fun validateResourceParameter(params: JobParameters, key: String, allowedPrefixes: List<String>) {
        // Absent is fine - this parameter is optional. Only validate a value
        // that was actually supplied.
        val value = params.getString(key) ?: return

        if (value.isBlank()) {
            throw JobParametersInvalidException("$key was supplied but is blank")
        }
        if (allowedPrefixes.none { value.startsWith(it) }) {
            throw JobParametersInvalidException(
                "$key ('$value') must start with one of $allowedPrefixes"
            )
        }
    }
}
