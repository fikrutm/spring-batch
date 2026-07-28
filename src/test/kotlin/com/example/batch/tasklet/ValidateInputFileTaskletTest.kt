package com.example.batch.tasklet

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.mockito.Mockito.`when`
import org.mockito.Mockito.mock
import org.springframework.batch.core.StepContribution
import org.springframework.batch.core.scope.context.ChunkContext
import org.springframework.batch.repeat.RepeatStatus
import org.springframework.core.io.ByteArrayResource
import org.springframework.core.io.Resource

/**
 * No real file ever touches disk here. Instead of pointing the tasklet at
 * `src/main/resources/input/persons.xml` (or a temp file on disk), we hand
 * it an in-memory `ByteArrayResource` - Spring's `Resource` equivalent of
 * wrapping bytes in a `ByteArrayInputStream`. For the "missing file" case, a
 * mocked `Resource` stands in for a `Jimfs`-style fake filesystem path: we
 * only need `exists()` to return false, so there's no reason to touch a
 * filesystem (real or in-memory) at all.
 */
class ValidateInputFileTaskletTest {

    // Tasklet.execute()'s parameters aren't actually read by this tasklet's
    // logic, so plain mocks are enough - no real StepExecution/JobExecution needed.
    private val contribution = mock(StepContribution::class.java)
    private val chunkContext = mock(ChunkContext::class.java)

    @Test
    fun `fails fast when the input resource does not exist`() {
        val missing = mock(Resource::class.java)
        `when`(missing.exists()).thenReturn(false)

        val tasklet = ValidateInputFileTasklet(missing)

        val ex = assertThrows(IllegalStateException::class.java) {
            tasklet.execute(contribution, chunkContext)
        }
        assertThat(ex.message).contains("not found")
    }

    @Test
    fun `fails fast when the input resource is empty`() {
        val empty = ByteArrayResource(ByteArray(0))

        val tasklet = ValidateInputFileTasklet(empty)

        val ex = assertThrows(IllegalStateException::class.java) {
            tasklet.execute(contribution, chunkContext)
        }
        assertThat(ex.message).contains("empty")
    }

    @Test
    fun `passes when the input resource has content`() {
        val nonEmpty = ByteArrayResource("<persons/>".toByteArray())

        val tasklet = ValidateInputFileTasklet(nonEmpty)

        val result = tasklet.execute(contribution, chunkContext)

        assertThat(result).isEqualTo(RepeatStatus.FINISHED)
    }
}
