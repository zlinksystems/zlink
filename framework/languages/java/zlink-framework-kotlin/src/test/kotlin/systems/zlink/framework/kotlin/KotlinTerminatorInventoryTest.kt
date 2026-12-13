package systems.zlink.framework.kotlin

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import java.lang.reflect.Method
import java.lang.reflect.Modifier
import java.nio.file.Files
import java.nio.file.Path
import java.util.jar.JarFile
import kotlin.reflect.KVisibility
import kotlin.reflect.full.extensionReceiverParameter
import kotlin.reflect.jvm.kotlinFunction
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.framework.JvmTerminatorInventory
import systems.zlink.framework.spots.ZLinkSpotRequestCall
import systems.zlink.framework.spots.ZLinkSpotSendCall
import systems.zlink.httpclient.ZLinkHttpRequestBuilder
import systems.zlink.stream.connector.ZLinkStreamRequestCall

class KotlinTerminatorInventoryTest {
    private val connectorFacade = "systems.zlink.framework.kotlin.ZLinkConnectorExtensionsKt"
    private val httpPackage = "systems.zlink.httpclient.kotlin"
    private val kotlinNames = JvmTerminatorInventory.sectionNames("Kotlin")
    private val frameworkClasses by lazy {
        val anchor = ZLinkKotlinRequestCall::class.java
        val output = Path.of(anchor.protectionDomain.codeSource.location.toURI())
        discover(
            listOf(output, output.parent.parent.resolve("java/main")),
            anchor.packageName,
            anchor,
        )
    }

    @Test
    fun kotlinServerWrappersAndTerminatorsMatchManifest() {
        val language = JvmTerminatorInventory.language("Kotlin")
        val discovered =
            frameworkClasses.filterNot { isConnectorMember(it) || it.name == connectorFacade }
        val functions = discovered.filter(::isFileFacade).flatMap(::facadeMethods)
        val actual =
            functions
                .filter { functionName(it) in kotlinNames }
                .map { method ->
                    val receiver = method.parameterTypes.firstOrNull()?.simpleName ?: ""
                    "${method.declaringClass.name}#${functionName(method)}#$receiver"
                }
                .toSet()
        val allowlist = language.required("facadeTerminatorFunctions")
        val fixed =
            mapOf(
                "systems.zlink.framework.kotlin.ZLinkCoroutineTurnAwaitKt#await#CompletionStage" to
                    "일반 CompletionStage helper로 ZLink call type API 밖이다."
            )
        val recorded =
            allowlist.associate { row ->
                "${row.required("facade").asText()}#${row.required("name").asText()}#${row.required("receiver").asText()}" to
                    row.required("reason").asText()
            }
        assertEquals(fixed.size, allowlist.size(), "Kotlin facade allowlist row count")
        assertEquals(fixed, recorded, "Kotlin facade allowlist")
        assertEquals(fixed.keys, actual, "Public Kotlin file-facade §16 methods")

        val surface = memberSurface(discovered)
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
        assertSuspending(surface.filterKeys { it.isInterface }.values.flatten())
    }

    @Test
    fun kotlinStreamConnectorMatchesManifest() {
        val inventory = JvmTerminatorInventory.packageLanguage("streamConnector", "Kotlin")
        val receiverPackage = ZLinkStreamRequestCall::class.java.packageName
        JvmTerminatorInventory.assertFilter(
            inventory,
            mapOf(
                "memberNamePrefixes" to listOf("ZLinkKotlin", "ZLinkStreamTyped"),
                "memberNameSuffix" to "Call",
                "memberKind" to "class",
                "facades" to listOf(connectorFacade),
                "receiverPackage" to receiverPackage,
                "receiverNamePrefix" to "ZLinkStream",
                "receiverNameSuffix" to "Call",
            ),
        )
        val lifecycle = "systems.zlink.framework.kotlin.ZLinkKotlinLifecycleCall"
        val members = memberSurface(frameworkClasses.filter(::isConnectorMember))
        val memberInventory = inventory.deepCopy<ObjectNode>()
        val memberRows =
            inventory.required("callTypes").filterNot {
                it.required("type").asText().substringBeforeLast('.') == receiverPackage
            }
        memberInventory.putArray("callTypes").addAll(memberRows)
        JvmTerminatorInventory.assertKotlinPackageMembers(
            memberInventory,
            members,
            ::isConnectorMember,
            setOf(lifecycle),
            mapOf(lifecycle to setOf("await")),
            ::functionName,
        )
        assertSuspending(members.values.flatten())
        val facade = frameworkClasses.single { it.name == connectorFacade }
        assertReceiverSurface(
            inventory.required("callTypes").filter {
                it.required("type").asText().substringBeforeLast('.') == receiverPackage
            },
            facadeMethods(facade),
            {
                it.packageName == receiverPackage &&
                    JvmTerminatorInventory.matches(it, "ZLinkStream", "Call")
            },
            inheritedNames = setOf("submit"),
        )
    }

    @Test
    fun kotlinHttpClientMatchesManifest() {
        val inventory = JvmTerminatorInventory.packageLanguage("httpClient", "Kotlin")
        val receiverPackage = ZLinkHttpRequestBuilder::class.java.packageName
        val facade =
            JvmTerminatorInventory.loadClass("$httpPackage.HttpClientCoroutinesKt", javaClass)
        val output = Path.of(facade.protectionDomain.codeSource.location.toURI())
        val classes = discover(listOf(output), httpPackage, facade)
        val packageOutputs =
            setOf(
                JvmTerminatorInventory.outputId(ZLinkKotlinRequestCall::class.java),
                JvmTerminatorInventory.outputId(facade),
            )
        val manifestOutputs =
            JvmTerminatorInventory.language("Java")
                .required("separatelyScannedPackages")
                .map { it.required("name").asText() }
                .toSet()
        assertEquals(
            manifestOutputs,
            packageOutputs,
            "Java manifest Kotlin outputs must have Kotlin scan owners",
        )
        JvmTerminatorInventory.assertFilter(
            inventory,
            mapOf(
                "facadePackage" to httpPackage,
                "receiverPackage" to receiverPackage,
                "receiverNamePrefix" to "ZLinkHttp",
                "receiverNameSuffix" to "RequestBuilder",
            ),
        )
        for ((type, methods) in memberSurface(classes)) {
            assertTrue(
                methods.none { functionName(it) in kotlinNames },
                "${type.name}: §16 method outside the receiver filter",
            )
        }
        assertReceiverSurface(
            inventory.required("callTypes").toList(),
            classes.filter(::isFileFacade).flatMap(::facadeMethods),
            {
                it.packageName == receiverPackage &&
                    JvmTerminatorInventory.matches(it, "ZLinkHttp", "RequestBuilder")
            },
        )
    }

    private fun assertReceiverSurface(
        rows: List<JsonNode>,
        methods: List<Method>,
        receiverFilter: (Class<*>) -> Boolean,
        inheritedNames: Set<String> = emptySet(),
    ) {
        val byReceiver = mutableMapOf<Class<*>, MutableList<String>>()
        for (method in methods) {
            val receiver =
                method.parameterTypes.firstOrNull()?.takeIf {
                    method.kotlinFunction?.extensionReceiverParameter != null
                }
            val name = functionName(method)
            if (receiver == null || !receiverFilter(receiver)) {
                assertTrue(
                    name !in kotlinNames,
                    "$method: §16 function outside the receiver filter",
                )
                continue
            }
            assertSuspending(listOf(method))
            byReceiver.getOrPut(receiver) { mutableListOf() }.add(name)
        }
        val expected = rows.associateBy { it.required("type").asText() }
        val actual = byReceiver.keys.associateBy { it.name }
        assertEquals(expected.size, rows.size, "Duplicate Kotlin receiver rows")
        assertTrue(
            expected.isNotEmpty() || actual.isNotEmpty(),
            "Kotlin receiver inventory is empty",
        )
        val differences = mutableListOf<String>()
        for (name in (expected.keys + actual.keys).sorted()) {
            val row = expected[name]
            val receiver = actual[name]
            if (row == null) {
                differences.add("$name: public Kotlin call receiver missing from terminators.json")
            } else if (receiver == null) {
                differences.add("$name: manifest receiver missing from public Kotlin API")
            } else {
                val terminators = JvmTerminatorInventory.names(row.required("terminators"))
                val other = JvmTerminatorInventory.optionalNames(row, "otherMethods")
                assertTrue(
                    terminators.isNotEmpty() && kotlinNames.containsAll(terminators),
                    "$name: invalid §16 names",
                )
                assertTrue(
                    other.intersect(kotlinNames).isEmpty(),
                    "$name: §16 names in otherMethods",
                )
                val extensions = byReceiver.getValue(receiver)
                val inherited =
                    JvmTerminatorInventory.publicMethods(receiver)
                        .map { it.name }
                        .filter { it in inheritedNames }
                val publicMethods = (extensions + inherited).toSet()
                val overloads = mutableMapOf<String, MutableMap<String, Int>>()
                (extensions + inherited)
                    .filter { it in kotlinNames }
                    .forEach { JvmTerminatorInventory.countOverload(overloads, it, false) }
                JvmTerminatorInventory.compareOverloads(row, name, overloads, differences)
                val recorded = terminators + other
                if (publicMethods != recorded) {
                    differences.add(
                        "$name: public methods ${publicMethods.sorted()}, manifest ${recorded.sorted()}"
                    )
                }
            }
        }
        assertTrue(differences.isEmpty(), differences.joinToString("\n"))
    }

    private fun discover(
        outputs: List<Path>,
        packageName: String,
        anchor: Class<*>,
    ): List<Class<*>> {
        val prefix = packageName.replace('.', '/') + "/"
        val entries =
            outputs.flatMap { output ->
                when {
                    Files.isDirectory(output.resolve(prefix)) ->
                        Files.walk(output.resolve(prefix)).use { files ->
                            files
                                .filter { Files.isRegularFile(it) }
                                .map { output.relativize(it).toString().replace('\\', '/') }
                                .toList()
                        }
                    Files.isRegularFile(output) ->
                        JarFile(output.toFile()).use { archive ->
                            archive.stream().map { it.name }.toList()
                        }
                    else -> emptyList()
                }
            }
        return entries
            .filter { it.startsWith(prefix) && it.endsWith(".class") }
            .distinct()
            .map {
                JvmTerminatorInventory.loadClass(
                    it.removeSuffix(".class").replace('/', '.'),
                    anchor,
                )
            }
            .filter(::isPublicClass)
            .also { assertTrue(it.isNotEmpty(), "No Kotlin outputs in $packageName") }
    }

    private fun isConnectorMember(type: Class<*>): Boolean =
        !type.isInterface &&
            !isFileFacade(type) &&
            (JvmTerminatorInventory.matches(type, "ZLinkKotlin", "Call") ||
                JvmTerminatorInventory.matches(type, "ZLinkStreamTyped", "Call"))

    private fun memberSurface(types: List<Class<*>>): Map<Class<*>, List<Method>> =
        types.filterNot(::isFileFacade).associateWith { type ->
            JvmTerminatorInventory.publicMethods(type).filter { method ->
                val function = method.kotlinFunction
                function == null || function.visibility == KVisibility.PUBLIC
            }
        }

    private fun facadeMethods(type: Class<*>): List<Method> =
        type.declaredMethods.filter { method ->
            val function = method.kotlinFunction
            Modifier.isPublic(method.modifiers) &&
                (function?.visibility == KVisibility.PUBLIC ||
                    (function == null && !method.isSynthetic))
        }

    private fun assertSuspending(methods: List<Method>) {
        methods
            .filter { functionName(it) in setOf("await", "yield") }
            .forEach { assertTrue(it.kotlinFunction?.isSuspend == true, "$it must be suspending") }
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
                    2,
                    4,
                    5 -> true // File facades and multifile parts expose top-level functions.
                    else -> false // Synthetic Kotlin classes do not define the source API.
                }
            }
    }

    private fun isFileFacade(type: Class<*>): Boolean =
        type.getAnnotation(Metadata::class.java)?.kind in setOf(2, 4, 5)

    private fun functionName(method: java.lang.reflect.Method): String =
        method.kotlinFunction?.name ?: method.name
}
