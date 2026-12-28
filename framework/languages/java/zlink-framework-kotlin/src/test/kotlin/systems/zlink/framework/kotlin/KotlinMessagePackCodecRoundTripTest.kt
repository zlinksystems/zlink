package systems.zlink.framework.kotlin

import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import systems.zlink.framework.codecs.msgpack.ZLinkMessagePackCodec

class KotlinMessagePackCodecRoundTripTest {
    @Test
    fun dataClassRoundTripsThroughTheMessagePackCodec() {
        val value = ProfileReply("kotlin:42", listOf("ready", "done"))
        val codec = ZLinkMessagePackCodec.defaultCodec()

        assertEquals(
            value,
            codec.decode(codec.encode("ProfileReply", value), ProfileReply::class.java),
        )
    }

    @Test
    fun usesFrameworkJsonPropertyNamesForKotlinProperties() {
        val value = KotlinNames("sample", true)
        val codec = ZLinkMessagePackCodec.defaultCodec()
        val encoded = codec.encode("KotlinNames", value)

        assertArrayEquals(
            byteArrayOf(
                0x82.toByte(), 0xa6.toByte(), 'x'.code.toByte(), 'V'.code.toByte(),
                'a'.code.toByte(), 'l'.code.toByte(), 'u'.code.toByte(), 'e'.code.toByte(),
                0xa6.toByte(), 's'.code.toByte(), 'a'.code.toByte(), 'm'.code.toByte(),
                'p'.code.toByte(), 'l'.code.toByte(), 'e'.code.toByte(),
                0xa7.toByte(), 'i'.code.toByte(), 's'.code.toByte(), 'R'.code.toByte(),
                'e'.code.toByte(), 'a'.code.toByte(), 'd'.code.toByte(), 'y'.code.toByte(),
                0xc3.toByte(),
            ),
            encoded.payload().toByteArray(),
        )
        assertEquals(value, codec.decode(encoded, KotlinNames::class.java))
    }

    @Test
    fun missingKotlinPrimitivePropertiesUseDefaultsAndExplicitNilFails() {
        val codec = ZLinkMessagePackCodec.defaultCodec()
        assertEquals(
            KotlinPrimitives(0, false),
            codec.decode(
                systems.zlink.stream.connector.ZLinkStreamEncodedPayload(
                    "KotlinPrimitives",
                    systems.zlink.contracts.messaging.Message.from(byteArrayOf(0x80.toByte())),
                    emptyMap(),
                ),
                KotlinPrimitives::class.java,
            ),
        )
        assertThrows(IllegalArgumentException::class.java) {
            codec.decode(
                systems.zlink.stream.connector.ZLinkStreamEncodedPayload(
                    "KotlinPrimitives",
                    systems.zlink.contracts.messaging.Message.from(
                        byteArrayOf(
                            0x81.toByte(), 0xa5.toByte(), 'c'.code.toByte(),
                            'o'.code.toByte(), 'u'.code.toByte(), 'n'.code.toByte(),
                            't'.code.toByte(), 0xc0.toByte(),
                        ),
                    ),
                    emptyMap(),
                ),
                KotlinPrimitives::class.java,
            )
        }
    }

    data class KotlinNames(val xValue: String, val isReady: Boolean)

    data class KotlinPrimitives(val count: Int, val ready: Boolean)

    data class ProfileReply(val id: String, val states: List<String>)
}
