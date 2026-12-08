package no.nav.tms.doknotstatus.converter

import no.nav.doknotifikasjon.schemas.Doknotifikasjon
import no.nav.doknotifikasjon.schemas.DoknotifikasjonStatus
import org.apache.avro.specific.SpecificRecord
import org.apache.avro.util.ClassSecurityValidator
import kotlin.reflect.KClass

object AvroAllowlist {
    private val allowList = listOf(
        DoknotifikasjonStatus::class,
    )

    private var isInitialized = false

    fun init() {
        if (!isInitialized) {
            allowAvroSchemas(allowList)
            isInitialized = true
        }
    }

    fun isAllowed(schema: KClass<out SpecificRecord>): Boolean {
        return ClassSecurityValidator.getGlobal().isTrusted(schema.java)
    }

    private fun allowAvroSchemas(allowList: List<KClass<out SpecificRecord>>) {
        val builder = ClassSecurityValidator.builder()

        allowList.forEach {
            builder.add(it.java)
        }

        ClassSecurityValidator.setGlobal(builder.build())
    }
}
