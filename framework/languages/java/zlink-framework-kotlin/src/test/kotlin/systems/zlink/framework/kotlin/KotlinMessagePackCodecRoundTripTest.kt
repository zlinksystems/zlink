package systems.zlink.framework.kotlin

import org.junit.jupiter.api.Assertions.assertEquals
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

    data class ProfileReply(val id: String, val states: List<String>)
}
