package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;

import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

final class ZLinkObjectCreationConfigurationErrorTest {
    private static final Duration WAIT = Duration.ofSeconds(5);

    @Test
    void missingLocationStoreFailsUserSpotAndActorCreationWithNotConfiguredStage()
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addRouteMesh("route-only")
                .listen("tcp://127.0.0.1:0")
                .channelName("outbound")
                .client();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            assertFailedStage(
                    () -> runtime.spotManager().create("room").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertFailedStage(
                    () -> runtime.spotManager().getOrCreate("room-1", "room").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.spotManager().create("room").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.spotManager().getOrCreate("room-2", "room").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);

            assertFailedStage(
                    () -> runtime.actorManager().create("actor-1", "player").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertFailedStage(
                    () -> runtime.actorManager().getOrCreate("actor-1", "player").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.actorManager().create("actor-2", "player").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.actorManager().getOrCreate("actor-2", "player").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            // Without the Store the answer does not depend on the Mesh name.
            assertFailedStage(
                    () -> runtime.spotManager().create("room").inMesh("missing").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertFailedStage(
                    () ->
                            runtime.actorManager()
                                    .create("actor-3", "player")
                                    .inMesh("missing")
                                    .submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
        }
    }

    @Test
    void objectRoleMeshWithoutLocationStoreFailsHostStartupWithNotConfigured() {
        var options = new DefaultZLinkFrameworkOptions();
        options.addRouteMesh("mesh-a").listen("tcp://127.0.0.1:0").objects().client();
        options.addRouteMesh("mesh-b").listen("tcp://127.0.0.1:0").objects().client();
        ZLinkConfigurationException error =
                assertThrows(
                        ZLinkConfigurationException.class,
                        () -> ZLinkFrameworkRuntimeTestAccess.start(options));
        assertEquals(ZLinkFrameworkErrorKind.NOT_CONFIGURED, error.kind(), error.getMessage());
    }

    @Test
    void omittedInMeshWithoutObjectRoleMeshFailsUserSpotAndActorCreationWithNotConfiguredStage()
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("route-only")
                .listen("tcp://127.0.0.1:0")
                .channelName("outbound")
                .client();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            assertFailedStage(
                    () -> runtime.spotManager().create("room").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertFailedStage(
                    () -> runtime.spotManager().getOrCreate("room-1", "room").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.spotManager().create("room").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);

            assertFailedStage(
                    () -> runtime.actorManager().create("actor-1", "player").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertFailedStage(
                    () -> runtime.actorManager().getOrCreate("actor-1", "player").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.actorManager().create("actor-2", "player").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.spotManager().getOrCreate("room-2", "room").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.actorManager().getOrCreate("actor-2", "player").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
        }
    }

    @Test
    void
            omittedInMeshWithMultipleObjectRoleMeshesFailsUserSpotAndActorCreationWithInvalidOperation()
                    throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("mesh-a").listen("tcp://127.0.0.1:0").objects().client();
        options.addRouteMesh("mesh-b").listen("tcp://127.0.0.1:0").objects().client();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            assertFailedStage(
                    () -> runtime.spotManager().create("room").submit(),
                    ZLinkFrameworkErrorKind.INVALID_OPERATION);
            assertFailedStage(
                    () -> runtime.spotManager().getOrCreate("room-1", "room").submit(),
                    ZLinkFrameworkErrorKind.INVALID_OPERATION);
            assertSyncFailure(
                    () -> runtime.spotManager().create("room").submit_sync(),
                    ZLinkFrameworkErrorKind.INVALID_OPERATION);

            assertFailedStage(
                    () -> runtime.actorManager().create("actor-1", "player").submit(),
                    ZLinkFrameworkErrorKind.INVALID_OPERATION);
            assertFailedStage(
                    () -> runtime.actorManager().getOrCreate("actor-1", "player").submit(),
                    ZLinkFrameworkErrorKind.INVALID_OPERATION);
            assertSyncFailure(
                    () -> runtime.actorManager().create("actor-2", "player").submit_sync(),
                    ZLinkFrameworkErrorKind.INVALID_OPERATION);
            assertSyncFailure(
                    () -> runtime.spotManager().getOrCreate("room-2", "room").submit_sync(),
                    ZLinkFrameworkErrorKind.INVALID_OPERATION);
            assertSyncFailure(
                    () -> runtime.actorManager().getOrCreate("actor-2", "player").submit_sync(),
                    ZLinkFrameworkErrorKind.INVALID_OPERATION);
        }
    }

    @Test
    void unknownInMeshFailsUserSpotAndActorCreationWithNotFoundStage() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("mesh-a").listen("tcp://127.0.0.1:0").objects().client();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            assertFailedStage(
                    () -> runtime.spotManager().create("room").inMesh("missing").submit(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertFailedStage(
                    () ->
                            runtime.spotManager()
                                    .getOrCreate("room-1", "room")
                                    .inMesh("missing")
                                    .submit(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertSyncFailure(
                    () -> runtime.spotManager().create("room").inMesh("missing").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);

            assertFailedStage(
                    () ->
                            runtime.actorManager()
                                    .create("actor-1", "player")
                                    .inMesh("missing")
                                    .submit(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertFailedStage(
                    () ->
                            runtime.actorManager()
                                    .getOrCreate("actor-1", "player")
                                    .inMesh("missing")
                                    .submit(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertSyncFailure(
                    () ->
                            runtime.actorManager()
                                    .create("actor-2", "player")
                                    .inMesh("missing")
                                    .submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertSyncFailure(
                    () ->
                            runtime.spotManager()
                                    .getOrCreate("room-2", "room")
                                    .inMesh("missing")
                                    .submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertSyncFailure(
                    () ->
                            runtime.actorManager()
                                    .getOrCreate("actor-2", "player")
                                    .inMesh("missing")
                                    .submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
        }
    }

    @Test
    void inMeshWithoutObjectRoleFailsUserSpotAndActorCreationWithNotFoundStage() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("mesh-a").listen("tcp://127.0.0.1:0").objects().client();
        options.addRouteMesh("route-only")
                .listen("tcp://127.0.0.1:0")
                .channelName("outbound")
                .client();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            assertFailedStage(
                    () -> runtime.spotManager().create("room").inMesh("route-only").submit(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertFailedStage(
                    () ->
                            runtime.spotManager()
                                    .getOrCreate("room-1", "room")
                                    .inMesh("route-only")
                                    .submit(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);

            assertFailedStage(
                    () ->
                            runtime.actorManager()
                                    .create("actor-1", "player")
                                    .inMesh("route-only")
                                    .submit(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertFailedStage(
                    () ->
                            runtime.actorManager()
                                    .getOrCreate("actor-1", "player")
                                    .inMesh("route-only")
                                    .submit(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertSyncFailure(
                    () ->
                            runtime.spotManager()
                                    .getOrCreate("room-2", "room")
                                    .inMesh("route-only")
                                    .submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
            assertSyncFailure(
                    () ->
                            runtime.actorManager()
                                    .getOrCreate("actor-2", "player")
                                    .inMesh("route-only")
                                    .submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_FOUND);
        }
    }

    @Test
    void drainingHostRejectsUserSpotCreationBeforeMeshConfigurationErrors() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("mesh-a").listen("tcp://127.0.0.1:0").objects().client();
        options.addRouteMesh("mesh-b").listen("tcp://127.0.0.1:0").objects().client();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            spots.beginDrain().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            var failure =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () -> runtime.spotManager().create("room").submit());
            assertEquals(ZLinkFrameworkErrorKind.REJECTED, failure.kind());
        }
    }

    @Test
    void hostWithoutSpotOrMeshServicesFailsUserSpotAndActorCreationWithNotConfiguredStage()
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            assertFailedStage(
                    () -> runtime.spotManager().create("room").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertFailedStage(
                    () -> runtime.spotManager().getOrCreate("room-1", "room").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.spotManager().create("room").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.spotManager().getOrCreate("room-2", "room").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);

            assertFailedStage(
                    () -> runtime.actorManager().create("actor-1", "player").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertFailedStage(
                    () -> runtime.actorManager().getOrCreate("actor-1", "player").submit(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.actorManager().create("actor-2", "player").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
            assertSyncFailure(
                    () -> runtime.actorManager().getOrCreate("actor-2", "player").submit_sync(),
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED);
        }
    }

    @Test
    void invalidActorIdFailsBeforeShutdownAndDoesNotMarkCallSubmitted() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("mesh-a").listen("tcp://127.0.0.1:0").objects().client();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var createCall = runtime.actorManager().create("", "player");
            assertThrows(ZLinkConfigurationException.class, createCall::submit);
            assertThrows(ZLinkConfigurationException.class, createCall::submit);

            var getOrCreateCall = runtime.actorManager().getOrCreate(null, "player");
            assertThrows(ZLinkConfigurationException.class, getOrCreateCall::submit);
            assertThrows(ZLinkConfigurationException.class, getOrCreateCall::submit);

            var blankTypeCreate = runtime.actorManager().create("actor-1", " ").inMesh("missing");
            assertThrows(ZLinkConfigurationException.class, blankTypeCreate::submit);
            assertThrows(ZLinkConfigurationException.class, blankTypeCreate::submit);

            var blankTypeGetOrCreate =
                    runtime.actorManager().getOrCreate("actor-1", "").inMesh("missing");
            assertThrows(ZLinkConfigurationException.class, blankTypeGetOrCreate::submit);
            assertThrows(ZLinkConfigurationException.class, blankTypeGetOrCreate::submit);

            runtime.close();
            var closedCreateCall = runtime.actorManager().create("", "player");
            assertThrows(ZLinkConfigurationException.class, closedCreateCall::submit);
            assertThrows(ZLinkConfigurationException.class, closedCreateCall::submit);

            var closedBlankType = runtime.actorManager().create("actor-1", " ");
            assertThrows(ZLinkConfigurationException.class, closedBlankType::submit);
            assertThrows(ZLinkConfigurationException.class, closedBlankType::submit);
        }
    }

    private static void assertFailedStage(
            Supplier<CompletionStage<?>> call, ZLinkFrameworkErrorKind expectedKind) {
        CompletionStage<?> stage = call.get();
        ExecutionException failure =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                stage.toCompletableFuture()
                                        .get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
        ZLinkFrameworkException typed =
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(expectedKind, typed.kind(), typed.getMessage());
    }

    private static void assertSyncFailure(Executable call, ZLinkFrameworkErrorKind expectedKind) {
        ZLinkFrameworkException typed = assertThrows(ZLinkFrameworkException.class, call);
        assertEquals(expectedKind, typed.kind(), typed.getMessage());
    }
}
