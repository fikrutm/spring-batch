package com.example.batch

/**
 * Central home for custom ExitStatus exit codes. Anything that *sets* a
 * custom exit code (PersonStepListener) and anything that *branches on* one
 * (BatchConfig's job flow, JobCompletionListener's summary) reads it from
 * here, so the two can never silently drift apart.
 */
object ExitCodes {
    const val COMPLETED_WITH_SKIPS = "COMPLETED WITH SKIPS"
}
