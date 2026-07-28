package com.example.batch.processor

import com.example.batch.exception.InvalidSalaryException
import com.example.batch.model.Person
import org.slf4j.LoggerFactory
import org.springframework.batch.item.ItemProcessor
import org.springframework.stereotype.Component
import java.math.BigDecimal

/**
 * Validates each Person. A missing/negative salary throws
 * InvalidSalaryException, which is registered as skippable on the Step -
 * this is what drives the SkipListener and skip-count-based ExitStatus logic.
 */
@Component
class PersonProcessor : ItemProcessor<Person, Person> {

    private val log = LoggerFactory.getLogger(PersonProcessor::class.java)

    override fun process(person: Person): Person {
        log.debug("Validating {}", person)

        val salary = person.salary
        if (salary == null || salary < BigDecimal.ZERO) {
            throw InvalidSalaryException("Invalid salary for person '${person.name}': $salary")
        }

        return person
    }
}
