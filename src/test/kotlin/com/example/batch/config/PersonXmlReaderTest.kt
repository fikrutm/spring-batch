package com.example.batch.config

import com.example.batch.model.Person
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.batch.item.ExecutionContext
import org.springframework.batch.item.xml.builder.StaxEventItemReaderBuilder
import org.springframework.core.io.ByteArrayResource
import org.springframework.oxm.jaxb.Jaxb2Marshaller
import java.math.BigDecimal

/**
 * Verifies the XML-to-Person parsing logic in isolation - built from an
 * in-memory ByteArrayResource rather than the real
 * src/main/resources/input/persons.xml, so this test can't be broken by
 * someone editing the sample data file, and doesn't depend on the
 * filesystem/classpath at all.
 */
class PersonXmlReaderTest {

    @Test
    fun `parses person fragments from an in-memory XML resource`() {
        val xml = """
            <persons>
                <person><name>Ada Lovelace</name><salary>99000</salary></person>
                <person><name>Alan Turing</name><salary>87000</salary></person>
            </persons>
        """.trimIndent()

        val marshaller = Jaxb2Marshaller().apply { setClassesToBeBound(Person::class.java) }

        val reader = StaxEventItemReaderBuilder<Person>()
            .name("testPersonReader")
            .resource(ByteArrayResource(xml.toByteArray()))
            .addFragmentRootElements("person")
            .unmarshaller(marshaller)
            .build()

        reader.open(ExecutionContext())
        try {
            assertThat(reader.read()).isEqualTo(Person("Ada Lovelace", BigDecimal("99000")))
            assertThat(reader.read()).isEqualTo(Person("Alan Turing", BigDecimal("87000")))
            assertThat(reader.read()).isNull()
        } finally {
            reader.close()
        }
    }
}
