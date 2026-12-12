package systems.zlink.framework.kotlin

import java.nio.file.Files
import java.nio.file.Path
import kotlin.reflect.KVisibility
import kotlin.reflect.jvm.kotlinFunction
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.framework.JvmTerminatorInventory
import systems.zlink.framework.spots.ZLinkSpotRequestCall
import systems.zlink.framework.spots.ZLinkSpotSendCall

class KotlinTerminatorInventoryTest {
    @Test
    fun kotlinServerWrappersAndTerminatorsMatchManifest() {
        val anchor = ZLinkKotlinRequestCall::class.java
        val output = Path.of(anchor.protectionDomain.codeSource.location.toURI())
        val packageName = anchor.packageName
        val packageDirectory = output.resolve(packageName.replace('.', '/'))
        val language = JvmTerminatorInventory.language("Kotlin")
        val names = language.required("terminators")
        val terminatorNames =
            setOf(
                names.required("async").asText(),
                names.required("blocking").asText(),
                names.required("yield").asText(),
            )

        // These wrappers share the package with the server API and belong to Stream Connector.
        val connectorTypes =
            setOf(
                ZLinkKotlinLifecycleCall::class.java,
                ZLinkKotlinRawRequestCall::class.java,
                ZLinkKotlinSendCall::class.java,
                ZLinkStreamTypedExpectNoneCall::class.java,
                ZLinkStreamTypedSequenceCall::class.java,
                ZLinkStreamTypedWaitCall::class.java,
            )
        val discovered =
            Files.list(packageDirectory).use { entries ->
                entries
                    .map { it.fileName.toString() }
                    .filter { it.endsWith(".class") }
                    .map {
                        JvmTerminatorInventory.loadClass(
                            "$packageName.${it.removeSuffix(".class")}",
                            anchor,
                        )
                    }
                    .filter { it !in connectorTypes && isPublicClass(it) }
                    .toList()
            }
        val facadeTerminatorMethods =
            discovered
                .filter { isFileFacade(it) }
                .flatMap { type ->
                    JvmTerminatorInventory.publicMethods(type)
                        .filter { method ->
                            val function = method.kotlinFunction
                            (function == null || function.visibility == KVisibility.PUBLIC) &&
                                method.name in terminatorNames
                        }
                        .map { method ->
                            val receiver = method.parameterTypes.firstOrNull()?.simpleName ?: ""
                            "${type.name}#${method.name}#$receiver"
                        }
                }
                .toSet()
        val allowedFacadeTerminatorMethods =
            setOf(
                // General CompletionStage helper, outside the ZLink call type API.
                "systems.zlink.framework.kotlin.ZLinkCoroutineTurnAwaitKt#await#CompletionStage",
                // Stream Connector convenience extension, outside the server call type API.
                "systems.zlink.framework.kotlin.ZLinkConnectorExtensionsKt#await#ZLinkStreamRequestCall",
            )
        assertEquals(
            allowedFacadeTerminatorMethods,
            facadeTerminatorMethods,
            "Public Kotlin file-facade §16 methods",
        )

        val surface =
            discovered
                .filterNot { isFileFacade(it) }
                .associateWith { type ->
                    JvmTerminatorInventory.publicMethods(type).filter { method ->
                        val function = method.kotlinFunction
                        function == null || function.visibility == KVisibility.PUBLIC
                    }
                }

        JvmTerminatorInventory.assertSurface(
            language,
            surface,
            "ZLinkKotlin",
            "Call",
            emptySet(),
            mapOf(
                ZLinkKotlinSpotRequestCall::class.java.name to ZLinkSpotRequestCall::class.java,
                ZLinkKotlinSpotSendCall::class.java.name to ZLinkSpotSendCall::class.java,
            ),
        )

        val suspendNames = setOf(names.required("async").asText(), names.required("yield").asText())
        surface
            .filterKeys { it.isInterface }
            .values
            .flatten()
            .forEach { method ->
                if (method.name in suspendNames) {
                    assertTrue(
                        method.kotlinFunction?.isSuspend == true,
                        "$method must be suspending",
                    )
                }
            }
    }

    private fun isPublicClass(type: Class<*>): Boolean {
        if (!JvmTerminatorInventory.isPublicType(type)) {
            return false
        }
        return generateSequence(type) { it.enclosingClass }
            .all {
                when (it.getAnnotation(Metadata::class.java)?.kind) {
                    null -> true
                    1 -> it.kotlin.visibility == KVisibility.PUBLIC
                    2, 4, 5 -> true // File facades and multifile parts expose top-level functions.
                    else -> false // Synthetic Kotlin classes do not define the source API.
                }
            }
    }

    private fun isFileFacade(type: Class<*>): Boolean =
        type.getAnnotation(Metadata::class.java)?.kind in setOf(2, 4, 5)
}
