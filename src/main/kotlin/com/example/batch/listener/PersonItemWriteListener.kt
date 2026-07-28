package com.example.batch.listener

import com.example.batch.model.Person
import org.slf4j.LoggerFactory
import org.springframework.batch.core.ItemWriteListener
import org.springframework.batch.item.Chunk
import org.springframework.stereotype.Component

/**
 * Fires around every call to PersonItemWriter.write(...) (i.e. once per chunk,
 * with the whole chunk of items, not per-item).
 */
@Component
class PersonItemWriteListener : ItemWriteListener<Person> {

    private val log = LoggerFactory.getLogger(PersonItemWriteListener::class.java)

    override fun beforeWrite(items: Chunk<out Person>) {
        log.debug("WRITE -> about to write chunk of {} item(s)", items.size())
    }

    override fun afterWrite(items: Chunk<out Person>) {
        log.debug("WRITE -> chunk of {} item(s) written successfully", items.size())
    }

    override fun onWriteError(exception: Exception, items: Chunk<out Person>) {
        log.error("WRITE -> failed to write chunk of {} item(s): {}", items.size(), exception.message, exception)
    }
}
