package com.example.batch.validation

import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.springframework.batch.core.JobParametersBuilder
import org.springframework.batch.core.JobParametersInvalidException

/**
 * Pure unit tests against plain JobParameters objects - no Spring context,
 * no filesystem, nothing to mock. This validator's whole job is "look at
 * these strings and decide", so it can be tested exactly that directly.
 */
class PersonSalaryJobParametersValidatorTest {

    private val validator = PersonSalaryJobParametersValidator()

    @Test
    fun `passes with no parameters at all - both are optional`() {
        assertDoesNotThrow { validator.validate(JobParametersBuilder().toJobParameters()) }
    }

    @Test
    fun `passes with valid classpath inputFile and file outputFile`() {
        val params = JobParametersBuilder()
            .addString("inputFile", "classpath:input/persons.xml")
            .addString("outputFile", "file:output/person_it_only.xml")
            .toJobParameters()

        assertDoesNotThrow { validator.validate(params) }
    }

    @Test
    fun `rejects a blank inputFile`() {
        val params = JobParametersBuilder().addString("inputFile", "  ").toJobParameters()

        val ex = assertThrows(JobParametersInvalidException::class.java) { validator.validate(params) }
        assertMessageContains(ex, "blank")
    }

    @Test
    fun `rejects an inputFile with an unsupported prefix`() {
        val params = JobParametersBuilder().addString("inputFile", "http://example.com/persons.xml").toJobParameters()

        val ex = assertThrows(JobParametersInvalidException::class.java) { validator.validate(params) }
        assertMessageContains(ex, "must start with")
    }

    @Test
    fun `rejects a classpath outputFile - output must be writable`() {
        val params = JobParametersBuilder().addString("outputFile", "classpath:input/persons.xml").toJobParameters()

        val ex = assertThrows(JobParametersInvalidException::class.java) { validator.validate(params) }
        assertMessageContains(ex, "must start with")
    }

    private fun assertMessageContains(ex: JobParametersInvalidException, expectedSubstring: String) {
        require(ex.message?.contains(expectedSubstring) == true) {
            "Expected exception message to contain '$expectedSubstring' but was: ${ex.message}"
        }
    }
}
