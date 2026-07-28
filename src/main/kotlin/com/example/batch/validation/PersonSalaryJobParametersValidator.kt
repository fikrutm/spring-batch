package com.example.batch.validation

import org.springframework.batch.core.JobParameters
import org.springframework.batch.core.JobParametersInvalidException
import org.springframework.batch.core.JobParametersValidator
import org.springframework.stereotype.Component

/**
 * Best practice: validate job parameters before the job repository even
 * creates a JobExecution, rather than discovering a bad parameter mid-run.
 * Here we just guard the optional `inputResource` override (see
 * application.yml / README for how to supply it), but in a real job this is
 * also where you'd enforce "this job must always run with a fresh runId" or
 * "this required parameter must be present".
 */
@Component
class PersonSalaryJobParametersValidator : JobParametersValidator {

    @Throws(JobParametersInvalidException::class)
    override fun validate(parameters: JobParameters?) {
        val inputOverride = parameters?.getString("inputResource")
        if (inputOverride != null && inputOverride.isBlank()) {
            throw JobParametersInvalidException("inputResource job parameter was supplied but blank")
        }
    }
}
