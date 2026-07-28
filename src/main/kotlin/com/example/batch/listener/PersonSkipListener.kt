package com.example.batch.listener

import com.example.batch.model.Person
import org.slf4j.LoggerFactory
import org.springframework.batch.core.SkipListener
import org.springframework.stereotype.Component

/**
 * Fires only when an item is actually skipped because of an exception that
 * was registered as skippable via .faultTolerant().skip(...) on the Step
 * (see BatchConfig). Separate from onReadError/onProcessError/onWriteError,
 * which fire for every error regardless of whether it ends up being skipped.
 */
@Component
class PersonSkipListener : SkipListener<Person, Person> {

    private val log = LoggerFactory.getLogger(PersonSkipListener::class.java)

    override fun onSkipInRead(t: Throwable) {
        log.warn("SKIP  -> record skipped during READ: {}", t.message)
    }

    override fun onSkipInProcess(item: Person, t: Throwable) {
        log.warn("SKIP  -> record skipped during PROCESS: {} | reason: {}", item, t.message)
    }

    override fun onSkipInWrite(item: Person, t: Throwable) {
        log.warn("SKIP  -> record skipped during WRITE: {} | reason: {}", item, t.message)
    }
}
