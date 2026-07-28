package com.example.batch.listener

import com.example.batch.model.Person
import org.slf4j.LoggerFactory
import org.springframework.batch.core.ItemProcessListener
import org.springframework.stereotype.Component

/**
 * Fires around every call to PersonProcessor.process(...).
 */
@Component
class PersonItemProcessListener : ItemProcessListener<Person, Person> {

    private val log = LoggerFactory.getLogger(PersonItemProcessListener::class.java)

    override fun beforeProcess(item: Person) {
        log.debug("PROC  -> validating {}", item)
    }

    override fun afterProcess(item: Person, result: Person?) {
        log.debug("PROC  -> {} passed validation", item)
    }

    override fun onProcessError(item: Person, e: Exception) {
        log.warn("PROC  -> {} FAILED validation: {}", item, e.message)
    }
}
