package com.example.batch.listener

import com.example.batch.ExitCodes
import com.example.batch.tasklet.SalarySummaryTasklet
import org.slf4j.LoggerFactory
import org.springframework.batch.core.BatchStatus
import org.springframework.batch.core.ExitStatus
import org.springframework.batch.core.JobExecution
import org.springframework.batch.core.JobExecutionListener
import org.springframework.stereotype.Component
import java.time.Duration

/**
 * Job-level listener. Purely an observer: it reports on the job, it does
 * not compute anything. The salary total comes from SalarySummaryTasklet
 * (via the Job's ExecutionContext); this listener's only job is to log a
 * clear final report and make sure the job's ExitStatus accurately reflects
 * what happened - including the restart-relevant STOPPED and FAILED cases,
 * not just the happy COMPLETED / COMPLETED WITH SKIPS paths.
 */
@Component
class JobCompletionListener : JobExecutionListener {

    private val log = LoggerFactory.getLogger(JobCompletionListener::class.java)

    override fun beforeJob(jobExecution: JobExecution) {
        log.info("================================================================")
        log.info(
            "JOB STARTING  : name={} id={} params={}",
            jobExecution.jobInstance.jobName,
            jobExecution.jobId,
            jobExecution.jobParameters
        )
        log.info("================================================================")
    }

    override fun afterJob(jobExecution: JobExecution) {
        val totalSkips = jobExecution.stepExecutions.sumOf { it.skipCount }

        // BatchStatus is the internal, framework-controlled outcome and is what
        // governs restart eligibility - never overwritten here. ExitStatus is the
        // externally reported, freely customizable signal; we enrich its exit
        // code/description per outcome, but always consistently with the real
        // BatchStatus so restart semantics stay honest.
        when (jobExecution.status) {
            BatchStatus.COMPLETED -> {
                if (totalSkips > 0) {
                    jobExecution.exitStatus = ExitStatus(
                        ExitCodes.COMPLETED_WITH_SKIPS,
                        "Job completed successfully but skipped $totalSkips invalid record(s)"
                    )
                }
            }

            BatchStatus.STOPPED -> {
                jobExecution.exitStatus = ExitStatus(
                    ExitStatus.STOPPED.exitCode,
                    "Job was stopped gracefully (see logs for the reason, e.g. skip-ratio threshold) - " +
                        "relaunch with the SAME job parameters to resume from the last committed chunk"
                )
            }

            BatchStatus.FAILED -> {
                val causes = jobExecution.allFailureExceptions.joinToString("; ") {
                    it.message ?: it.javaClass.simpleName
                }
                jobExecution.exitStatus = ExitStatus(
                    ExitStatus.FAILED.exitCode,
                    "Job failed: $causes - fix the underlying issue, then relaunch with the SAME " +
                        "job parameters to resume from the last completed step"
                )
            }

            else -> Unit
        }

        val runtime = Duration.between(jobExecution.startTime, jobExecution.endTime)
        val context = jobExecution.executionContext

        log.info("================================================================")
        log.info("JOB FINISHED  : name={} id={}", jobExecution.jobInstance.jobName, jobExecution.jobId)
        log.info("BatchStatus   : {}", jobExecution.status)
        log.info("ExitStatus    : {} ({})", jobExecution.exitStatus.exitCode, jobExecution.exitStatus.exitDescription)
        log.info("Runtime       : {} ms", runtime.toMillis())
        log.info("----------------------------------------------------------------")

        if (context.containsKey(SalarySummaryTasklet.TOTAL_SALARY_KEY)) {
            log.info("SALARY SUMMARY (computed by SalarySummaryTasklet)")
            log.info("  Persons written : {}", context.getInt(SalarySummaryTasklet.PERSONS_WRITTEN_KEY))
            log.info("  Records skipped : {}", totalSkips)
            log.info("  Total salary    : {}", context.get(SalarySummaryTasklet.TOTAL_SALARY_KEY))
        } else {
            log.info("No salary summary available - salarySummaryStep did not run " +
                "(job was {} before reaching it)", jobExecution.status)
        }
        log.info("================================================================")
    }
}
