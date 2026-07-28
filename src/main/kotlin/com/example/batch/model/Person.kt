package com.example.batch.model

import jakarta.xml.bind.annotation.XmlAccessType
import jakarta.xml.bind.annotation.XmlAccessorType
import jakarta.xml.bind.annotation.XmlElement
import jakarta.xml.bind.annotation.XmlRootElement
import java.math.BigDecimal

/**
 * Maps to a single <person> fragment inside persons.xml, e.g.
 *
 * <person>
 *     <name>Jane Doe</name>
 *     <salary>65000</salary>
 *     <department>IT</department>
 * </person>
 *
 * Every constructor parameter has a default value, so Kotlin generates a
 * no-arg constructor - JAXB requires one to instantiate the class while
 * unmarshalling.
 */
@XmlRootElement(name = "person")
@XmlAccessorType(XmlAccessType.FIELD)
data class Person(
    @field:XmlElement(name = "name")
    var name: String = "",

    @field:XmlElement(name = "salary")
    var salary: BigDecimal? = null,

    @field:XmlElement(name = "department")
    var department: String? = null
)
