package com.example.batch.exception

/**
 * Thrown by PersonProcessor when a Person record has a missing or negative
 * salary. Registered as a "skippable" exception on the Step so that Spring
 * Batch's fault-tolerance kicks in (see BatchConfig.personStep()), which in
 * turn drives the SkipListener and the "COMPLETED WITH SKIPS" custom
 * ExitStatus demonstrated in this project.
 */
class InvalidSalaryException(message: String) : RuntimeException(message)
