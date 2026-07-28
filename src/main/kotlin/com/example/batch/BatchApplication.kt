package com.example.batch

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

/**
 * Entry point. With spring.batch.job.enabled=true (see application.yml),
 * Spring Boot will automatically run the single defined Job (personSalaryJob)
 * on startup and then exit.
 */
@SpringBootApplication
class BatchApplication

fun main(args: Array<String>) {
    runApplication<BatchApplication>(*args)
}
