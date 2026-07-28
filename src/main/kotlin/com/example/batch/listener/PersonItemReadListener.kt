package com.example.batch.listener

import com.example.batch.model.Person
import org.slf4j.LoggerFactory
import org.springframework.batch.core.ItemReadListener
import org.springframework.stereotype.Component

/**
 * Fires around every single item read from persons.xml.
 */
@Component
class PersonItemReadListener : ItemReadListener<Person> {

    private val log = LoggerFactory.getLogger(PersonItemReadListener::class.java)

    override fun beforeRead() {
        log.debug("READ  -> about to read next <person> fragment")
    }

    override fun afterRead(item: Person) {
        log.info("READ  -> {}", item)
    }

    override fun onReadError(ex: Exception) {
        log.error("READ  -> error while reading from persons.xml: {}", ex.message, ex)
    }
}
