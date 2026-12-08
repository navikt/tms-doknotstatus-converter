package no.nav.tms.doknotstatus.converter

import com.fasterxml.jackson.databind.ObjectMapper
import io.kotest.assertions.throwables.shouldNotThrow
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.runBlocking
import no.nav.doknotifikasjon.schemas.Doknotifikasjon
import no.nav.doknotifikasjon.schemas.DoknotifikasjonStatus
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.OffsetResetStrategy
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Test
import java.time.LocalDateTime
import java.time.ZonedDateTime

const val TEST_GROUP_ID = "group_id"

class DoknotifikasjonStatusConverterTest {

    private val doknotTopicPartition = TopicPartition("beskjed", 0)
    private val mockProducer = KafkaTestUtil.createMockProducer<String, String>()
    private val doknotKafkaConsumer = MockConsumer<String, DoknotifikasjonStatus>(OffsetResetStrategy.EARLIEST).also {
        it.subscribe(listOf(doknotTopicPartition.topic()))
        it.rebalance(listOf(doknotTopicPartition))
        it.updateBeginningOffsets(mapOf(doknotTopicPartition to 0))
        it.schedulePollTask { syncTransaction() }
    }

    @Test
    fun `DoknotifikasjonStatus-schema er godtatt av avro`() {
        DoknotifikasjonStatusConverter(
            consumer = doknotKafkaConsumer,
            producer = mockProducer,
            doknotifikasjonStatusTopic = "stub",
            brukervarselTopic = "stub"
        ) // Trigg initialisering av allowList

        AvroAllowlist.isAllowed(DoknotifikasjonStatus::class) shouldBe true
    }

    @Test
    fun `Konverter doknotstatus-melding til intern river-melding`() {
        val doknotifikasjonStatusConverter = DoknotifikasjonStatusConverter(
            consumer = doknotKafkaConsumer,
            producer = mockProducer,
            doknotifikasjonStatusTopic = "doknotifikasjonStatusTopic",
            brukervarselTopic = "brukerVarselTopic"
        )

        val doknotStatus = createDoknotifikasjonStatus("123")

        doknotKafkaConsumer.addRecord(
            ConsumerRecord(
                doknotTopicPartition.topic(),
                doknotTopicPartition.partition(),
                0,
                doknotStatus.getBestillerId(),
                doknotStatus
            )
        )

        runBlocking {
            doknotifikasjonStatusConverter.startPolling()
            KafkaTestUtil.delayUntilCommittedOffset(doknotKafkaConsumer, doknotTopicPartition.topic(), 1)
            doknotifikasjonStatusConverter.stopPolling()
        }

        mockProducer.history().size shouldBe 1
        val eksternVarslingStatusJson = ObjectMapper().readTree(mockProducer.history().first().value())
        eksternVarslingStatusJson.has("@event_name") shouldBe true
        eksternVarslingStatusJson["@event_name"].asText() shouldBe "eksternVarslingStatus"
        eksternVarslingStatusJson["eventId"].asText() shouldBe doknotStatus.getBestillingsId()
        eksternVarslingStatusJson["bestillerAppnavn"].asText() shouldBe doknotStatus.getBestillerId()
        eksternVarslingStatusJson["status"].asText() shouldBe doknotStatus.getStatus()
        eksternVarslingStatusJson["melding"].asText() shouldBe doknotStatus.getMelding()
        eksternVarslingStatusJson["distribusjonsId"].asLong() shouldBe doknotStatus.getDistribusjonId()
        eksternVarslingStatusJson["tidspunkt"].let {
            it.isNull shouldBe false
            shouldNotThrow<Exception> {
                LocalDateTime.parse(it.asText())
            }
        }
        eksternVarslingStatusJson["tidspunktZ"].let {
            it.isNull shouldBe false
            shouldNotThrow<Exception> {
                ZonedDateTime.parse(it.asText())
            }
        }


    }

    private fun createDoknotifikasjonStatus(
        bestillingsId: String,
        bestiller: String = "dummyBestiller",
        status: String = "INFO",
        melding: String = "notifikasjon sendt via mail",
        kanal: String = "mail",
        distribusjonsId: Long = 1L
    ): DoknotifikasjonStatus {
        return DoknotifikasjonStatus.newBuilder()
            .setBestillingsId(bestillingsId)
            .setBestillerId(bestiller)
            .setStatus(status)
            .setMelding(melding)
            .setKanal(kanal)
            .setDistribusjonId(distribusjonsId)
            .build()
    }

    private fun syncTransaction() {
        val latest = mockProducer.consumerGroupOffsetsHistory()
            .mapNotNull { it[TEST_GROUP_ID] }
            .lastOrNull()

        if (latest != null) {
            doknotKafkaConsumer.commitAsync(latest) { _, _, ->
                doknotKafkaConsumer.schedulePollTask { syncTransaction() }
            }
        } else {
            doknotKafkaConsumer.commitAsync { _, _, ->
                doknotKafkaConsumer.schedulePollTask { syncTransaction() }
            }
        }
    }
}
