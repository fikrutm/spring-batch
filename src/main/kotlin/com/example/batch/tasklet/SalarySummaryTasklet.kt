package com.example.batch.tasklet

import org.slf4j.LoggerFactory
import org.springframework.batch.core.StepContribution
import org.springframework.batch.core.scope.context.ChunkContext
import org.springframework.batch.core.step.tasklet.Tasklet
import org.springframework.batch.repeat.RepeatStatus
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Component
import java.math.BigDecimal

/**
 * Owns the "sum the salaries" business logic as a single, self-contained
 * unit of work - a Tasklet - rather than smearing an accumulator across
 * ItemWriteListener/JobExecutionListener callbacks.
 *
 * Why this is the better home for aggregation:
 *  - It's restart-safe by construction: it re-derives the total from what's
 *    actually durably persisted (the `person` table) rather than from
 *    in-memory state that a singleton Spring bean would lose on process
 *    restart.
 *  - It's independently testable: you can unit test "given rows in the
 *    table, produce this summary" without spinning up the whole chunk step
 *    or its listeners.
 *  - It only runs when the upstream step's ExitStatus says it's meaningful
 *    to run (see BatchConfig's job flow) - it's skipped entirely if
 *    personStep was STOPPED or FAILED, so it never reports a summary for a
 *    run that didn't actually finish reading the file.
 *
 * The result is written into the Job's ExecutionContext (not just logged)
 * so JobExecutionListener can report it without recomputing anything -
 * listeners stay observers, tasklets stay the owners of business state.
 */
@Component
class SalarySummaryTasklet(private val jdbcTemplate: JdbcTemplate) : Tasklet {

    private val log = LoggerFactory.getLogger(SalarySummaryTasklet::class.java)

    override fun execute(contribution: StepContribution, chunkContext: ChunkContext): RepeatStatus {
        val row = jdbcTemplate.queryForObject(
            "SELECT COUNT(*), COALESCE(SUM(salary), 0) FROM person"
        ) { rs, _ -> rs.getInt(1) to rs.getBigDecimal(2) } ?: (0 to BigDecimal.ZERO)

        val (personsWritten, totalSalary) = row
        log.info("SUMMARY -> persons written={} totalSalary={}", personsWritten, totalSalary)

        val jobContext = chunkContext.stepContext.stepExecution.jobExecution.executionContext
        jobContext.putInt(PERSONS_WRITTEN_KEY, personsWritten)
        jobContext.put(TOTAL_SALARY_KEY, totalSalary)

        return RepeatStatus.FINISHED
    }

    companion object {
        const val PERSONS_WRITTEN_KEY = "summary.personsWritten"
        const val TOTAL_SALARY_KEY = "summary.totalSalary"
    }
}
