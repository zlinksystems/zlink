package systems.zlink.framework.kotlin

import java.lang.reflect.Modifier
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.Duration
import java.util.concurrent.CompletionStage
import kotlin.coroutines.Continuation
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile
import systems.zlink.framework.configuration.ZLinkCoreHwmProfile
import systems.zlink.framework.configuration.ZLinkFrameworkOptions
import systems.zlink.framework.configuration.ZLinkInboundDispatchOptions
import systems.zlink.framework.configuration.ZLinkStreamNodeBuilder
import systems.zlink.framework.locations.ZLinkLocationOptions
import systems.zlink.framework.monitoring.ZLinkFrameworkRuntimeStatus
import systems.zlink.framework.monitoring.ZLinkHostCapacityStatus
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime
import systems.zlink.framework.spots.ZLinkEntrySpotContext
import systems.zlink.framework.spots.ZLinkSpotClosingContext
import systems.zlink.framework.spots.ZLinkSpotContext

class KotlinPublicSurfaceContractTest {
    private val facadeClasses =
        listOf(
                "ZLinkConnectorExtensionsKt",
                "ZLinkCoroutineHandlerOptionsKt",
                "ZLinkCoroutineTurnAwaitKt",
                "ZLinkDispatchOptionsExtensionsKt",
                "ZLinkFrameworkExtensionsKt",
                "ZLinkLocationExtensionsKt",
                "ZLinkMessageExtensionsKt",
                "ZLinkOneWayCallsKt",
                "ZLinkSpotHandlerRegistryExtensionsKt",
            )
            .map { Class.forName("systems.zlink.framework.kotlin.$it") }

    @Test
    fun sessionSealTimeoutUsesTheInheritedRootLocationSurfaceOnly() {
        assertEquals(
            Duration::class.java,
            ZLinkLocationOptions::class.java.getMethod("sessionRelocationSealTimeout").returnType,
        )
        assertEquals(
            Void.TYPE,
            ZLinkLocationOptions::class
                .java
                .getMethod("setSessionRelocationSealTimeout", Duration::class.java)
                .returnType,
        )
        Assertions.assertThrows(NoSuchMethodException::class.java) {
            ZLinkStreamNodeBuilder::class
                .java
                .getMethod("sessionRelocationSealTimeout", Duration::class.java)
        }
    }

    @Test
    fun hostCapacityUsesTheInheritedExactJavaRuntimeSurface() {
        assertEquals(
            ZLinkHostCapacityStatus::class.java,
            ZLinkFrameworkRuntimeStatus::class.java.getMethod("capacity").returnType,
        )
        assertEquals(
            Void.TYPE,
            ZLinkFrameworkRuntime::class.java.getMethod("resetCapacityMetrics").returnType,
        )
        assertEquals(
            ZLinkInboundDispatchOptions::class.java,
            ZLinkFrameworkOptions::class.java.getMethod("configureInboundDispatch").returnType,
        )
        assertEquals(
            Int::class.javaPrimitiveType,
            ZLinkInboundDispatchOptions::class
                .java
                .getMethod("applicationJobQueuePauseThresholdPercent")
                .returnType,
        )
        assertEquals(
            Void.TYPE,
            ZLinkInboundDispatchOptions::class
                .java
                .getMethod(
                    "setApplicationJobQueueResumeThresholdPercent",
                    Int::class.javaPrimitiveType,
                )
                .returnType,
        )
        assertEquals(
            listOf("COMPACT", "LOW_LATENCY", "BALANCED", "THROUGHPUT"),
            ZLinkCoreHwmProfile.entries.map { it.name },
        )
        assertEquals(
            listOf("COMPACT", "LOW_LATENCY", "BALANCED", "THROUGHPUT"),
            ZLinkApplicationJobQueueProfile.entries.map { it.name },
        )
        Assertions.assertThrows(NoSuchMethodException::class.java) {
            ZLinkFrameworkRuntime::class.java.getMethod("resetCoreHwmBudgetMetrics")
        }
    }

    private fun inheritedCapacity(status: ZLinkFrameworkRuntimeStatus): ZLinkHostCapacityStatus =
        status.capacity()

    private fun inheritedCapacityReset(runtime: ZLinkFrameworkRuntime) {
        runtime.resetCapacityMetrics()
    }

    @Test
    fun canonicalOneWayWrappersHideJavaCalls() {
        val wrapperTypes =
            listOf(
                ZLinkKotlinMessageSendCall::class.java,
                ZLinkKotlinRequestCall::class.java,
                ZLinkKotlinClient::class.java,
                ZLinkKotlinFanoutClient::class.java,
                ZLinkKotlinRouteClient::class.java,
                ZLinkKotlinActorClient::class.java,
                ZLinkKotlinActorCreateCall::class.java,
                ZLinkKotlinActorManager::class.java,
                ZLinkKotlinSpotCreateCall::class.java,
                ZLinkKotlinSpotManager::class.java,
                ZLinkKotlinSessionClient::class.java,
                ZLinkKotlinSessionSendCall::class.java,
                ZLinkKotlinSessionReplyCall::class.java,
                ZLinkKotlinWorkerCall::class.java,
            )
        wrapperTypes
            .flatMap { it.declaredMethods.asList() }
            .forEach { method ->
                if (
                    method.declaringClass == ZLinkKotlinRequestCall::class.java &&
                        method.name == "submit"
                ) {
                    assertEquals(
                        systems.zlink.framework.channels.ZLinkRequestStage::class.java,
                        method.returnType,
                    )
                } else {
                    assertFalse(
                        method.returnType.name.startsWith("systems.zlink.framework.channels.ZLink"),
                        "Java call return leaked from ${method.declaringClass.simpleName}.${method.name}",
                    )
                }
                assertFalse(
                    method.parameterTypes.any {
                        it.name.startsWith("systems.zlink.framework.channels.ZLink")
                    },
                    "Java call parameter leaked from ${method.declaringClass.simpleName}.${method.name}",
                )
            }
    }

    @Test
    fun spotWrappersExposeCanonicalFluentState() {
        assertPublicMethodCounts(
            "ZLinkKotlinSpotSendCall",
            mapOf("metadata" to 1, "instanceSpot" to 2, "inMesh" to 1, "await" to 1),
        )
        assertPublicMethodCounts(
            "ZLinkKotlinSpotRequestCall",
            mapOf(
                "metadata" to 1,
                "instanceSpot" to 2,
                "inMesh" to 1,
                "timeout" to 1,
                "submit" to 1,
                "await" to 1,
                "yield" to 1,
            ),
        )
        assertPublicMethodCounts(
            "ZLinkKotlinSpotCreateCall",
            mapOf(
                "inMesh" to 1,
                "request" to 1,
                "timeout" to 1,
                "await" to 1,
                "yield" to 1,
                "submit_sync" to 1,
            ),
        )
        assertPublicMethodCounts("ZLinkKotlinSpotManager", mapOf("create" to 1, "getOrCreate" to 1))
    }

    @Test
    fun actorManagerWrapperExposesCanonicalFluentState() {
        assertPublicMethodCounts(
            "ZLinkKotlinActorCreateCall",
            mapOf(
                "inMesh" to 1,
                "request" to 1,
                "timeout" to 1,
                "await" to 1,
                "yield" to 1,
                "submit_sync" to 1,
            ),
        )
        assertPublicMethodCounts(
            "ZLinkKotlinActorManager",
            mapOf("create" to 1, "getOrCreate" to 1, "destroy" to 1),
        )
    }

    @Test
    fun `one way projections preserve call and completion types`() {
        assertTrue(
            ZLinkKotlinClient::class.java.methods.any {
                it.name == "sendToChannel" &&
                    it.returnType == ZLinkKotlinMessageSendCall::class.java
            }
        )
        assertTrue(
            ZLinkKotlinRouteClient::class.java.methods.count {
                it.name.startsWith("sendTo") &&
                    it.returnType == ZLinkKotlinMessageSendCall::class.java
            } >= 2
        )
        // kotlin/interfaces/stream-session.ko.md:83-84 projects both relay overloads onto
        // ZLinkKotlinSubmissionCall, not onto the channel send call.
        assertEquals(
            2,
            ZLinkKotlinSessionActor::class.java.methods.count {
                it.name == "relay" && it.returnType == ZLinkKotlinSubmissionCall::class.java
            },
        )
    }

    @Test
    fun `one way coroutine surface exposes await and no yield alternative`() {
        val oneWayTypes =
            listOf(
                ZLinkKotlinMessageSendCall::class.java,
                ZLinkKotlinSessionSendCall::class.java,
                ZLinkKotlinSessionReplyCall::class.java,
            )
        assertTrue(
            oneWayTypes.all { type ->
                type.declaredMethods.any { method ->
                    method.name == "await" &&
                        method.parameterTypes.lastOrNull() == Continuation::class.java
                }
            }
        )
        assertFalse(
            oneWayTypes.any { type ->
                type.declaredMethods.any { it.name.contains("yield", ignoreCase = true) }
            }
        )

        val surfaceClasses =
            listOf(
                Class.forName("systems.zlink.framework.kotlin.ZLinkCoroutineTurnAwaitKt"),
                Class.forName("systems.zlink.framework.kotlin.ZLinkFrameworkExtensionsKt"),
                Class.forName("systems.zlink.framework.kotlin.ZLinkConnectorExtensionsKt"),
                Class.forName("systems.zlink.framework.kotlin.ZLinkOneWayCallsKt"),
            )
        val publicMethods =
            surfaceClasses
                .flatMap { it.declaredMethods.asList() }
                .filter { Modifier.isPublic(it.modifiers) }

        assertFalse(
            publicMethods.any { method ->
                method.parameterTypes.any { it.simpleName.contains("CancellationToken") }
            }
        )
    }

    @Test
    fun `connector Java request calls expose no typed coroutine terminator`() {
        val methods =
            Class.forName("systems.zlink.framework.kotlin.ZLinkConnectorExtensionsKt")
                .declaredMethods
                .filter { Modifier.isPublic(it.modifiers) }

        val signatures = methods.map { method -> method.name to method.parameterTypes.toList() }
        assertEqualsDistinct(signatures)
        // Connector requests return Kotlin builders, whose await() methods own the typed
        // and raw coroutine terminators. No Java call awaitReply extension belongs here.
        assertFalse(methods.any { it.name == "awaitReply" })
        assertEquals(2, methods.count { it.name == "await" })
        assertFalse(methods.any { it.name == "awaitTyped" })
        assertFalse(
            methods.any { method ->
                method.name == "await" &&
                    method.parameterTypes.first().simpleName == "ZLinkTypedStreamRequestCall"
            }
        )
    }

    @Test
    fun `documented Kotlin types and function names remain public`() {
        val expectedTypes =
            setOf(
                "ZLinkSuspendingRequestHandler",
                "ZLinkSuspendingSendHandler",
                "ZLinkSuspendingPublishHandler",
                "ZLinkSuspendingRouteRequestHandler",
                "ZLinkSuspendingRouteSendHandler",
                "ZLinkSuspendingSpotPacketHandler",
                "ZLinkSuspendingSpotRequestHandler",
                "ZLinkSuspendingSpotSubscriptionHandler",
                "ZLinkSuspendingSpotTimerHandler",
                "ZLinkSuspendingEntrySpotActorSendHandler",
                "ZLinkSuspendingEntrySpotActorRequestHandler",
                "ZLinkSuspendingSpotActorSendHandler",
                "ZLinkSuspendingSpotActorRequestHandler",
                "ZLinkSuspendingTypedSessionPacketHandler",
                "ZLinkSuspendingActorFactory",
                "ZLinkSuspendingSpot",
                "ZLinkSuspendingEntrySpot",
                "ZLinkSuspendingInstanceSpot",
                "ZLinkSuspendingSession",
                "ZLinkCoroutineSuspendHandlerInvoker",
                "ZLinkKotlinLifecycleCall",
                "ZLinkKotlinSendCall",
                "ZLinkKotlinActorCreateCall",
                "ZLinkKotlinActorManager",
                "ZLinkKotlinSpotOutbound",
                "ZLinkKotlinSpotCreateCall",
                "ZLinkKotlinSpotManager",
                "ZLinkKotlinStreamConnector",
                "ZLinkStreamTypedWaitCall",
            )
        expectedTypes.forEach { Class.forName("systems.zlink.framework.kotlin.$it") }

        val publicFunctionNames =
            facadeClasses
                .flatMap { it.declaredMethods.asList() }
                .filter { Modifier.isPublic(it.modifiers) }
                .map { it.name }
                .toSet()
        val expectedFunctionNames =
            setOf(
                "addActorFactory",
                "addEntrySpot",
                "addHandler",
                "addHandlersFromPackageOf",
                "addInstanceSpotFactory",
                "addPacket",
                "addPublishHandler",
                "addPublishHandlerForMessage",
                "addPublishHandlerForMessageAndPacketName",
                "addRequestHandler",
                "addRouteRequestHandler",
                "addRouteSendHandler",
                "addSendHandler",
                "addSessionPacketHandler",
                "addSpotFactory",
                "actorRef",
                "asFlow",
                "await",
                "awaitReply",
                "bindOrGetActor",
                "configureStreamCompression",
                "configureDispatch",
                "decode",
                "ensureActor",
                "errors",
                "findActor",
                "isPeerReady",
                "kotlin",
                "listServiceSummaries",
                "listTopology",
                "messageOf",
                "messages",
                "publishToTopic",
                "request",
                "requestToActorAwait",
                "requestToChannel",
                "requestToSpot",
                "registerSession",
                "send",
                "snapshot",
                "status",
                "topology",
                "useCoroutineHandlers",
                "useFilter",
                "waitFor",
                "withDefaultStreamCompression",
                "withLz4StreamCompression",
                "withStreamCompression",
                "withoutStreamCompression",
            )
        assertTrue(
            publicFunctionNames.containsAll(expectedFunctionNames),
            "missing Kotlin public functions: ${expectedFunctionNames - publicFunctionNames}",
        )
    }

    @Test
    fun `Kotlin application contracts have one source owner without changing FQNs`() {
        val sourceRoot = Path.of("src/main/kotlin/systems/zlink/framework/kotlin")
        val contractRoot = sourceRoot.resolve("contracts")
        assertTrue(Files.isRegularFile(contractRoot.resolve("ZLinkOneWayContracts.kt")))
        assertTrue(Files.isRegularFile(contractRoot.resolve("ZLinkSuspendingHandlers.kt")))
        assertFalse(Files.exists(sourceRoot.resolve("ZLinkSuspendingHandlers.kt")))

        val runtimeSource = Files.readString(sourceRoot.resolve("ZLinkOneWayCalls.kt"))
        assertFalse(
            Regex("(?m)^interface\\s+ZLinkKotlin").containsMatchIn(runtimeSource),
            "Kotlin call contracts must be declared under the contracts source owner",
        )

        // Moving source ownership must not rename the public package.
        assertEquals(
            "systems.zlink.framework.kotlin",
            ZLinkKotlinMessageSendCall::class.java.packageName,
        )
        assertEquals(
            "systems.zlink.framework.kotlin",
            ZLinkSuspendingInstanceSpot::class.java.packageName,
        )
    }

    @Test
    fun `suspending Spot exposes relocation readiness completion bridge`() {
        val type = ZLinkSuspendingSpot::class.java
        val suspending =
            type.declaredMethods.single { it.name == "onRelocationReadyCompletedSuspending" }
        assertTrue(Modifier.isProtected(suspending.modifiers))
        assertEquals(
            systems.zlink.framework.spots.ZLinkSpotRelocationReadyCompletion::class.java,
            suspending.parameterTypes.first(),
        )
        val bridge =
            type.getMethod(
                "onRelocationReadyCompleted",
                systems.zlink.framework.spots.ZLinkSpotRelocationReadyCompletion::class.java,
            )
        assertEquals(CompletionStage::class.java, bridge.returnType)
    }

    @Test
    fun `suspending Spot lifecycle matches the exact interface`() {
        assertSuspendingSpotLifecycle(ZLinkSuspendingSpot::class.java, ZLinkSpotContext::class.java)
        assertSuspendingSpotLifecycle(
            ZLinkSuspendingEntrySpot::class.java,
            ZLinkEntrySpotContext::class.java,
        )

        val timerSpotBound =
            ZLinkSuspendingSpotTimerHandler::class.java.typeParameters.single().bounds.single()
        assertEquals(Any::class.java, timerSpotBound)
        val packetSpotBound =
            ZLinkSuspendingSpotPacketHandler::class.java.typeParameters.first().bounds.single()
        assertEquals(Any::class.java, packetSpotBound)
    }

    private fun assertSuspendingSpotLifecycle(type: Class<*>, contextType: Class<*>) {
        val contextGetter =
            type.methods.single { it.name == "getContext" && it.parameterCount == 0 }
        assertTrue(Modifier.isAbstract(contextGetter.modifiers))
        assertEquals(contextType, contextGetter.returnType)

        val contextBridge = type.methods.single { it.name == "context" && it.parameterCount == 0 }
        assertTrue(Modifier.isFinal(contextBridge.modifiers))
        assertEquals(contextType, contextBridge.returnType)

        val closingBridge =
            type.methods.single {
                it.name == "onClosing" &&
                    it.parameterTypes.contentEquals(arrayOf(ZLinkSpotClosingContext::class.java))
            }
        assertTrue(Modifier.isFinal(closingBridge.modifiers))
        assertEquals(CompletionStage::class.java, closingBridge.returnType)
        assertFalse(type.declaredMethods.any { it.name == "onClosing" && it.parameterCount == 0 })

        val suspending =
            type.declaredMethods.single {
                it.name == "onClosingSuspending" &&
                    it.parameterTypes.contentEquals(
                        arrayOf(ZLinkSpotClosingContext::class.java, Continuation::class.java)
                    )
            }
        assertTrue(Modifier.isProtected(suspending.modifiers))
    }

    @Test
    fun `documented top level extension overloads remain fixed`() {
        assertFacadeMethodCounts(
            "ZLinkConnectorExtensionsKt",
            mapOf(
                "kotlin" to 1,
                "withDefaultStreamCompression" to 1,
                "withLz4StreamCompression" to 1,
                "withStreamCompression" to 1,
                "withoutStreamCompression" to 1,
                "await" to 2,
                "waitFor" to 1,
                "messages" to 1,
                "errors" to 1,
                "request" to 2,
            ),
        )
        assertFacadeMethodCounts(
            "ZLinkCoroutineHandlerOptionsKt",
            mapOf("useCoroutineHandlers" to 2),
        )
        assertFacadeMethodCounts("ZLinkCoroutineTurnAwaitKt", mapOf("await" to 1))
        assertFacadeMethodCounts(
            "ZLinkDispatchOptionsExtensionsKt",
            mapOf("configureDispatch" to 1),
        )
        assertFacadeMethodCounts(
            "ZLinkFrameworkExtensionsKt",
            mapOf(
                "awaitReply" to 4,
                "yieldReply" to 4,
                "yieldWorker" to 1,
                "requestToActorAwait" to 2,
                "findActor" to 1,
                "ensureActor" to 2,
                "snapshot" to 1,
                "actorRef" to 1,
                "isPeerReady" to 1,
                "bindOrGetActor" to 1,
                "send" to 3,
                "request" to 2,
                "sendToSpotCall" to 1,
                "requestToSpotAwait" to 1,
                "publishToTopic" to 1,
                "configureStreamCompression" to 1,
                "addHandlersFromPackageOf" to 1,
                "useFilter" to 1,
                "addEntrySpot" to 1,
                "addSpotFactory" to 1,
                "addInstanceSpotFactory" to 1,
                "addActorFactory" to 1,
                "preserveStateWith" to 3,
                "addPublishHandlerForMessage" to 1,
                "addPublishHandlerForMessageAndPacketName" to 1,
                "addPublishHandler" to 2,
                "registerSession" to 1,
                "addSessionPacketHandler" to 1,
                "addRouteSendHandler" to 2,
                "addRouteRequestHandler" to 1,
                "addSendHandler" to 2,
                "addRequestHandler" to 2,
            ),
        )
        assertFacadeMethodCounts(
            "ZLinkLocationExtensionsKt",
            mapOf(
                "topology" to 1,
                "status" to 1,
                "findActorLocation" to 1,
                "findSpotLocation" to 1,
                "listObjectLocations" to 1,
                "listTopology" to 1,
                "listServiceSummaries" to 1,
                "asFlow" to 1,
            ),
        )
        assertFacadeMethodCounts("ZLinkMessageExtensionsKt", mapOf("messageOf" to 2, "decode" to 1))
        assertFacadeMethodCounts(
            "ZLinkSpotHandlerRegistryExtensionsKt",
            mapOf("addHandler" to 1, "addPacket" to 1, "addTimer" to 3),
        )
        assertFacadeMethodCounts(
            "ZLinkOneWayCallsKt",
            mapOf(
                "kotlin" to 11,
                "requestToActor" to 1,
                "requestToChannel" to 3,
                "requestToNode" to 1,
                "requestToSpot" to 3,
                "sendToSpot" to 1,
            ),
        )
    }

    @Test
    fun `one way Kotlin calls expose only await coroutine completion`() {
        val oneWayTypes =
            listOf(
                ZLinkKotlinMessageSendCall::class.java,
                ZLinkKotlinSessionSendCall::class.java,
                ZLinkKotlinSessionReplyCall::class.java,
            )
        oneWayTypes.forEach { type ->
            val methods = type.declaredMethods.filter { Modifier.isPublic(it.modifiers) }
            assertEquals(1, methods.count { it.name == "await" })
            assertFalse(methods.any { it.name.contains("yield", ignoreCase = true) })
            assertFalse(
                methods.any { method ->
                    method.returnType == CompletionStage::class.java ||
                        method.parameterTypes.any { it == CompletionStage::class.java }
                }
            )
        }

        val typedWaitMethods =
            Class.forName("systems.zlink.framework.kotlin.ZLinkStreamTypedWaitCall")
                .declaredMethods
                .filter { Modifier.isPublic(it.modifiers) }
        assertFalse(typedWaitMethods.any { it.name == "submit" })
    }

    @Test
    fun `Kotlin connector wrappers expose exactly the documented method groups`() {
        assertPublicMethodCounts(
            "ZLinkKotlinStreamConnector",
            mapOf(
                "isConnected" to 1,
                "getState" to 1,
                "getOptions" to 1,
                "getPendingDispatchCount" to 1,
                "receivedCount" to 1,
                "on" to 3,
                "onErrorReceived" to 1,
                "onRequestSending" to 1,
                "onAdmissionWaiting" to 1,
                "onAdmissionQueued" to 1,
                "onAdmissionPosition" to 1,
                "onDisconnected" to 1,
                "onConnectionStateChanged" to 1,
                "connect" to 1,
                "close" to 1,
                "dispatch" to 1,
                "send" to 2,
                "request" to 2,
                // Common spec 32 §6.2 requires a close-reason read surface in
                // every language; the Kotlin list in
                // stream-connector/languages/java/03-stream-connector.ko.md §12
                // names it, so the wrapper carries it rather than making the
                // caller unwrap the Java connector.
                "closeReason" to 1,
                // stream-connector/languages/java/03-stream-connector.ko.md §12
                // declares waitFor, expectNone and waitForSequence on the Kotlin
                // connector, and common spec 32 §10.1 requires each of the three
                // to offer both the named path and the payload-type path.
                "waitFor" to 2,
                "expectNone" to 2,
                "waitForSequence" to 2,
                "messages" to 3,
                "errors" to 1,
                "repliesReceived" to 1,
                "actors" to 1,
                "actor" to 1,
                "actorBound" to 1,
                "actorUnbound" to 1,
            ),
        )
        assertPublicMethodCounts(
            "ZLinkKotlinStreamActor",
            mapOf(
                "getActorId" to 1,
                "isBound" to 1,
                "send" to 2,
                "request" to 2,
                "on" to 3,
                "messages" to 3,
            ),
        )
        assertPublicMethodCounts(
            "ZLinkKotlinRawRequestCall",
            mapOf("packetName" to 1, "metadata" to 1, "timeout" to 1, "compress" to 1, "await" to 1),
        )
        assertPublicMethodCounts(
            "systems.zlink.framework.kotlin.stream.ZLinkKotlinRequestCall",
            mapOf("packetName" to 1, "metadata" to 1, "timeout" to 1, "compress" to 1, "await" to 1),
        )
        assertPublicMethodCounts("ZLinkKotlinLifecycleCall", mapOf("await" to 1))
        assertPublicMethodCounts(
            "ZLinkKotlinSendCall",
            mapOf(
                // The one-way send builder carries the same steps as the
                // Java ZLinkStreamSendCall.
                "packetName" to 1,
                "metadata" to 2,
                "compress" to 1,
                "submit" to 1,
                "await" to 1,
            ),
        )
        assertPublicMethodCounts(
            "ZLinkStreamTypedWaitCall",
            mapOf("timeout" to 1, "where" to 1, "await" to 1),
        )
        assertPublicMethodCounts(
            "ZLinkStreamTypedExpectNoneCall",
            mapOf("within" to 1, "await" to 1),
        )
        assertPublicMethodCounts(
            "ZLinkStreamTypedSequenceCall",
            mapOf("expect" to 1, "timeout" to 1, "await" to 1),
        )
    }

    @Test
    fun `RouteMesh runtime options use the contracted Java projection`() {
        val type = Class.forName("systems.zlink.framework.channels.ZLinkRouteMeshRuntimeOptions")
        assertFalse(type.methods.any { it.name == "meshNode" })
        assertEquals(
            "systems.zlink.framework.channels.ZLinkMeshChannelRuntimeOptions",
            type.getMethod("channel", String::class.java, String::class.java).returnType.name,
        )
        assertEquals(
            "systems.zlink.framework.channels.ZLinkMeshPlacementRuntimeOptions",
            type.getMethod("mesh", String::class.java).returnType.name,
        )
        assertEquals(
            "systems.zlink.framework.channels.ZLinkMeshChannelRuntimeOptions",
            type.getMethod("channel", String::class.java).returnType.name,
        )
    }

    @Test
    fun `documented Kotlin APIs retain their exact JVM descriptors`() {
        val expectedHashes =
            mapOf(
                "ZLinkConnectorExtensionsKt" to
                    "10a3dea344e1e6490bb7b9bca90316a2270c62d31206d160151952c4e7ca47d5",
                "ZLinkCoroutineHandlerOptionsKt" to
                    "67fda6a26015bcd374098db883ec13f012b2536da914e6b3e8fb0f6aea9e86f4",
                "ZLinkCoroutineTurnAwaitKt" to
                    "0e58ca9d82f2e14d26e4763e955296534d7ce8e863c8fdd5b5231148a5661d5f",
                "ZLinkDispatchOptionsExtensionsKt" to
                    "2638e59c7f57be05d687be9f366dda0c5421d8ee59fa4105a82e52d7f13fa110",
                "ZLinkFrameworkExtensionsKt" to
                    "82da35ac68af4bf2f7444bcf1052149bc339d88670688baa5f66ae7e8404b609",
                "ZLinkLocationExtensionsKt" to
                    "6b50002598f83c1e5d7a0054b758dc3ad5711645fcc64cd46c67807d13f08563",
                "ZLinkMessageExtensionsKt" to
                    "77ec5d78879dc243678140f1f99b9046f58b035ebf72a838f1f691e15c8673a7",
                "ZLinkSpotHandlerRegistryExtensionsKt" to
                    "d92110bc3d42d0dc2c3a5056e52992567df4604cdad2d2c02cb0fec4777abdd7",
                //  Stream Connector wrapper public descriptors are pinned separately from
                //  the framework extensions because their contract changes together.
                "ZLinkKotlinStreamConnector" to
                    "63bb807e9e88326e0f01c8cc0f8d50dccd2903482b173aab3f24d5118af28e90",
                "ZLinkKotlinStreamActor" to
                    "7484a864e32d1776e58ac49b20c5abdcab11fb02e5d32047077f68149c03d630",
                "ZLinkKotlinRawRequestCall" to
                    "058cc51936de4e054bba28decc643dd4854d8c48b25434bb639fec569a4bc44b",
                "systems.zlink.framework.kotlin.stream.ZLinkKotlinRequestCall" to
                    "dd6909047da7ea8e7341ae0c692feb08a5198c886992a1b8bd42b5ffe647d754",
                "ZLinkKotlinLifecycleCall" to
                    "bef9eb581a23386b7802f54c64e3fec57c9920a17745c00c59195f7e67949aa5",
                "ZLinkKotlinSendCall" to
                    "dca3ddd35276a190fa5f79289f2771312f7305178cc1260a31fa00e1a99b8e44",
                "ZLinkStreamTypedWaitCall" to
                    "6385a73bc528712e6d0f31512ba8f29c1951b2c347c48b6001f03c34e80d84f4",
            )
        // Report every drifted type at once. Failing on the first one left the remaining
        // goldens unverified for as long as the first entry stayed red.
        val drifted =
            expectedHashes.mapNotNull { (typeName, expectedHash) ->
                val signatures = publicJvmSignatures(typeName)
                val actualHash =
                    MessageDigest.getInstance("SHA-256")
                        .digest((signatures.joinToString("\n") + "\n").toByteArray())
                        .joinToString("") { byte -> "%02x".format(byte) }
                if (actualHash == expectedHash) {
                    null
                } else {
                    "$typeName expected=$expectedHash actual=$actualHash signatures=$signatures"
                }
            }
        assertTrue(
            drifted.isEmpty(),
            "Kotlin JVM descriptors changed:\n${drifted.joinToString("\n")}",
        )
    }

    private fun publicJvmSignatures(typeName: String): List<String> =
        Class.forName(if ('.' in typeName) typeName else "systems.zlink.framework.kotlin.$typeName")
            .declaredMethods
            .filter { method ->
                Modifier.isPublic(method.modifiers) &&
                    method.name != "awaitFrameworkStage" &&
                    method.name != "locationPages" &&
                    !method.name.endsWith("\$default") &&
                    !method.name.startsWith("access\$") &&
                    !method.name.startsWith("getInner")
            }
            .map { method ->
                method.name +
                    " " +
                    method.parameterTypes.joinToString(
                        separator = "",
                        prefix = "(",
                        postfix = ")",
                    ) {
                        jvmDescriptor(it)
                    } +
                    jvmDescriptor(method.returnType)
            }
            .sorted()

    private fun jvmDescriptor(type: Class<*>): String =
        when {
            type.isArray -> type.name.replace('.', '/')
            !type.isPrimitive -> "L${type.name.replace('.', '/')};"
            type == Void.TYPE -> "V"
            type == Boolean::class.javaPrimitiveType -> "Z"
            type == Byte::class.javaPrimitiveType -> "B"
            type == Char::class.javaPrimitiveType -> "C"
            type == Short::class.javaPrimitiveType -> "S"
            type == Int::class.javaPrimitiveType -> "I"
            type == Long::class.javaPrimitiveType -> "J"
            type == Float::class.javaPrimitiveType -> "F"
            type == Double::class.javaPrimitiveType -> "D"
            else -> error("unsupported primitive JVM type: $type")
        }

    private fun assertPublicMethodCounts(typeName: String, expected: Map<String, Int>) {
        val actual =
            Class.forName(
                    if ('.' in typeName) typeName else "systems.zlink.framework.kotlin.$typeName"
                )
                .declaredMethods
                .filter {
                    Modifier.isPublic(it.modifiers) &&
                        !it.name.startsWith("getInner") &&
                        !it.name.startsWith("access\$")
                }
                .groupingBy { it.name }
                .eachCount()
        assertEquals(expected, actual, "$typeName public method overloads changed")
    }

    private fun assertFacadeMethodCounts(typeName: String, expected: Map<String, Int>) {
        val ignoredNames = setOf("awaitFrameworkStage", "locationPages")
        val actual =
            Class.forName("systems.zlink.framework.kotlin.$typeName")
                .declaredMethods
                .filter { method ->
                    Modifier.isPublic(method.modifiers) &&
                        method.name !in ignoredNames &&
                        !method.name.endsWith("\$default") &&
                        !method.name.startsWith("access\$")
                }
                .groupingBy { it.name }
                .eachCount()
        assertEquals(expected, actual, "$typeName public extension overloads changed")
    }

    private fun assertExtensionReturnCount(
        receiver: Class<*>,
        methodName: String,
        returnType: Class<*>,
        expected: Int,
    ) {
        val methods =
            Class.forName("systems.zlink.framework.kotlin.ZLinkFrameworkExtensionsKt")
                .declaredMethods
                .filter { method ->
                    Modifier.isPublic(method.modifiers) &&
                        method.name == methodName &&
                        method.parameterTypes.firstOrNull() == receiver &&
                        method.returnType == returnType
                }
        assertEquals(expected, methods.size)
    }

    private fun assertStageResultType(owner: Class<*>, methodName: String, resultType: Class<*>) {
        val methods = owner.methods.filter { it.name == methodName }
        assertTrue(methods.isNotEmpty())
        methods.forEach { method ->
            assertTrue(method.genericReturnType.typeName.contains(resultType.name))
        }
    }

    private fun assertEqualsDistinct(signatures: List<Pair<String, List<Class<*>>>>) {
        assertTrue(signatures.size == signatures.distinct().size)
    }
}
