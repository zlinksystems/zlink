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
        val packageRelativePath = packageName.replace('.', '/')
        val outputDirectories =
            listOf(output, output.parent.parent.resolve("java/main"))
                .filter { Files.isDirectory(it.resolve(packageRelativePath)) }
        val language = JvmTerminatorInventory.language("Kotlin")
        val names = language.required("terminators")
        val terminatorNames =
            setOf(
                names.required("async").asText(),
                names.required("blocking").asText(),
                names.required("yield").asText(),
            )

        val exclusions = language.required("excludedTypes")
        val excludedTypes =
            exclusions.associate { row ->
                row.required("type").asText() to row.required("reason").asText()
            }
        val connectorReason =
            "Stream Connector는 서버 §16 gate 범위 밖(.NET gate #188과 같은 범위); §1의 Connector 행은 Connector gate가 맡는다."
        val fixedExcludedTypes =
            listOf(
                "systems.zlink.framework.kotlin.ZLinkKotlinLifecycleCall",
                "systems.zlink.framework.kotlin.ZLinkKotlinRawRequestCall",
                "systems.zlink.framework.kotlin.ZLinkKotlinSendCall",
                "systems.zlink.framework.kotlin.ZLinkStreamTypedExpectNoneCall",
                "systems.zlink.framework.kotlin.ZLinkStreamTypedSequenceCall",
                "systems.zlink.framework.kotlin.ZLinkStreamTypedWaitCall",
                "systems.zlink.framework.kotlin.stream.ZLinkKotlinRequestCall",
            ).associateWith { connectorReason }
        assertEquals(fixedExcludedTypes, excludedTypes, "Kotlin excluded types and reasons")
        val discovered =
            outputDirectories.flatMap { classOutput ->
                val packageDirectory = classOutput.resolve(packageRelativePath)
                Files.walk(packageDirectory).use { entries ->
                    entries
                        .filter { Files.isRegularFile(it) && it.toString().endsWith(".class") }
                        .map {
                            val relative = packageDirectory.relativize(it).toString()
                            "$packageName.${relative.removeSuffix(".class").replace('/', '.').replace('\\', '.')}"
                        }
                        .map { JvmTerminatorInventory.loadClass(it, anchor) }
                        .filter { isPublicClass(it) }
                        .toList()
                }
            }.distinct()
        val discoveredExcludedTypes = discovered.map { it.name }.toSet().intersect(fixedExcludedTypes.keys)
        assertEquals(fixedExcludedTypes.keys, discoveredExcludedTypes, "Present excluded Kotlin types")
        val included = discovered.filterNot { it.name in excludedTypes }
        val facadeTerminatorMethods =
            included
                .filter { isFileFacade(it) }
                .flatMap { type ->
                    JvmTerminatorInventory.publicMethods(type)
                        .filter { method ->
                            val function = method.kotlinFunction
                            (function == null || function.visibility == KVisibility.PUBLIC) &&
                                (function?.name ?: method.name) in terminatorNames
                        }
                        .map { method ->
                            val receiver = method.parameterTypes.firstOrNull()?.simpleName ?: ""
                            "${type.name}#${functionName(method)}#$receiver"
                        }
                }
                .toSet()
        val facadeAllowlist = language.required("facadeTerminatorFunctions")
        val allowedFacadeTerminatorMethods = facadeAllowlist.associate { row ->
            "${row.required("facade").asText()}#${row.required("name").asText()}#${row.required("receiver").asText()}" to
                row.required("reason").asText()
        }
        val fixedFacadeMethods =
            mapOf(
                "systems.zlink.framework.kotlin.ZLinkCoroutineTurnAwaitKt#await#CompletionStage" to
                    "일반 CompletionStage helper로 ZLink call type API 밖이다.",
                "systems.zlink.framework.kotlin.ZLinkConnectorExtensionsKt#await#ZLinkStreamRequestCall" to
                    "Stream Connector convenience extension으로 서버 §16 gate 범위 밖이다.",
            )
        assertEquals(fixedFacadeMethods, allowedFacadeTerminatorMethods, "Kotlin facade allowlist")
        assertEquals(
            allowedFacadeTerminatorMethods.keys,
            facadeTerminatorMethods,
            "Public Kotlin file-facade §16 methods",
        )

        val surface =
            included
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
            ::functionName,
        )

        val suspendNames = setOf(names.required("async").asText(), names.required("yield").asText())
        surface
            .filterKeys { it.isInterface }
            .values
            .flatten()
            .forEach { method ->
                if (functionName(method) in suspendNames) {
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

    private fun functionName(method: java.lang.reflect.Method): String =
        method.kotlinFunction?.name ?: method.name
}
