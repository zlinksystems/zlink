package systems.zlink.framework.kotlin

import java.time.Duration
import kotlin.reflect.KClass
import systems.zlink.contracts.core.RoutingId
import systems.zlink.framework.actors.ActorRef
import systems.zlink.framework.actors.ZLinkActorCreateResult
import systems.zlink.framework.messaging.ZLinkMessage
import systems.zlink.framework.spots.ZLinkSpotCreateResult
import systems.zlink.framework.streams.ZLinkSessionDispatchContext

/**
 * Kotlin one-way terminal. Successful completion means local queue admission; delivery and handler
 * completion are outside this result boundary.
 */
interface ZLinkKotlinMessageSendCall {
    fun metadata(key: String, value: String): ZLinkKotlinMessageSendCall

    fun submit_sync()

    suspend fun await()
}

interface ZLinkKotlinSubmissionCall {
    fun submit_sync()

    suspend fun await()
}

interface ZLinkKotlinRequestCall<TReply : Any> {
    fun submit_sync(): TReply

    fun submit(): systems.zlink.framework.channels.ZLinkRequestStage<TReply>

    fun metadata(key: String, value: String): ZLinkKotlinRequestCall<TReply>

    fun timeout(timeout: Duration): ZLinkKotlinRequestCall<TReply>

    suspend fun await(): TReply

    suspend fun yield(): TReply
}

interface ZLinkKotlinClient {
    fun sendToChannel(channelName: String, message: Any): ZLinkKotlinMessageSendCall

    fun <TReply : Any> requestToChannel(
        channelName: String,
        request: Any,
        replyType: KClass<TReply>,
    ): ZLinkKotlinRequestCall<TReply>
}

interface ZLinkKotlinFanoutClient {
    fun publish(channelName: String, topic: String, event: Any): ZLinkKotlinSubmissionCall

    fun publish(channelName: String, event: Any): ZLinkKotlinSubmissionCall
}

interface ZLinkKotlinRouteClient {
    fun sendToNode(meshName: String, target: RoutingId, message: Any): ZLinkKotlinMessageSendCall

    fun <TReply : Any> requestToNode(
        meshName: String,
        target: RoutingId,
        request: Any,
        replyType: KClass<TReply>,
    ): ZLinkKotlinRequestCall<TReply>

    fun sendToChannel(channelName: String, message: Any): ZLinkKotlinMessageSendCall

    fun <TReply : Any> requestToChannel(
        channelName: String,
        request: Any,
        replyType: KClass<TReply>,
    ): ZLinkKotlinRequestCall<TReply>
}

interface ZLinkKotlinSpotOutbound {
    fun sendToSpot(spotId: String, message: Any): ZLinkKotlinSpotSendCall

    fun <TReply : Any> requestToSpot(
        spotId: String,
        request: Any,
        replyType: KClass<TReply>,
    ): ZLinkKotlinSpotRequestCall<TReply>

    fun publish(channelName: String, topic: String, message: Any): ZLinkKotlinSubmissionCall

    fun sendToChannel(channelName: String, message: Any): ZLinkKotlinMessageSendCall

    fun <TReply : Any> requestToChannel(
        channelName: String,
        request: Any,
        replyType: KClass<TReply>,
    ): ZLinkKotlinRequestCall<TReply>
}

interface ZLinkKotlinActorClient {
    fun sendToActor(actorId: String, message: Any): ZLinkKotlinMessageSendCall

    fun <TReply : Any> requestToActor(
        actorId: String,
        request: Any,
        replyType: KClass<TReply>,
    ): ZLinkKotlinRequestCall<TReply>
}

interface ZLinkKotlinActorCreateCall {
    fun submit_sync(): ZLinkActorCreateResult

    fun inMesh(meshName: String): ZLinkKotlinActorCreateCall

    fun request(request: Any): ZLinkKotlinActorCreateCall

    fun timeout(timeout: Duration): ZLinkKotlinActorCreateCall

    suspend fun await(): ZLinkActorCreateResult

    suspend fun yield(): ZLinkActorCreateResult
}

interface ZLinkKotlinActorManager {
    fun create(actorId: String, actorType: String): ZLinkKotlinActorCreateCall

    fun getOrCreate(actorId: String, actorType: String): ZLinkKotlinActorCreateCall

    /**
     * Destroys the exact actor incarnation. Returns when the actor is recorded as being destroyed,
     * wherever the call is made; the remaining cleanup is not awaited and its failure is only
     * recorded in the owner's diagnostics. The rules are those of
     * [systems.zlink.framework.actors.ZLinkActorManager.destroy].
     */
    suspend fun destroy(actor: ActorRef): Boolean
}

interface ZLinkKotlinSpotSendCall {
    fun metadata(key: String, value: String): ZLinkKotlinSpotSendCall

    fun instanceSpot(): ZLinkKotlinSpotSendCall

    fun instanceSpot(stableType: String): ZLinkKotlinSpotSendCall

    fun inMesh(meshName: String): ZLinkKotlinSpotSendCall

    suspend fun await()
}

interface ZLinkKotlinSpotRequestCall<TReply : Any> {
    fun submit(): systems.zlink.framework.channels.ZLinkRequestStage<TReply>

    fun metadata(key: String, value: String): ZLinkKotlinSpotRequestCall<TReply>

    fun instanceSpot(): ZLinkKotlinSpotRequestCall<TReply>

    fun instanceSpot(stableType: String): ZLinkKotlinSpotRequestCall<TReply>

    fun inMesh(meshName: String): ZLinkKotlinSpotRequestCall<TReply>

    fun timeout(timeout: Duration): ZLinkKotlinSpotRequestCall<TReply>

    suspend fun await(): TReply

    suspend fun yield(): TReply
}

interface ZLinkKotlinSpotCreateCall {
    fun submit_sync(): ZLinkSpotCreateResult

    fun inMesh(meshName: String): ZLinkKotlinSpotCreateCall

    fun request(request: Any): ZLinkKotlinSpotCreateCall

    fun timeout(timeout: Duration): ZLinkKotlinSpotCreateCall

    suspend fun await(): ZLinkSpotCreateResult

    suspend fun yield(): ZLinkSpotCreateResult
}

interface ZLinkKotlinSpotManager {
    fun create(stableType: String): ZLinkKotlinSpotCreateCall

    fun getOrCreate(spotId: String, stableType: String): ZLinkKotlinSpotCreateCall
}

interface ZLinkKotlinSessionSendCall {
    fun submit_sync()

    fun metadata(key: String, value: String): ZLinkKotlinSessionSendCall

    fun compress(): ZLinkKotlinSessionSendCall

    suspend fun await()
}

interface ZLinkKotlinSessionReplyCall {
    fun submit_sync()

    fun compress(): ZLinkKotlinSessionReplyCall

    suspend fun await()
}

interface ZLinkKotlinSessionClient {
    fun send(message: Any): ZLinkKotlinSessionSendCall

    fun reply(message: Any): ZLinkKotlinSessionReplyCall
}

interface ZLinkKotlinSessionActor {
    fun relay(message: ZLinkMessage): ZLinkKotlinSubmissionCall

    fun relay(
        dispatch: ZLinkSessionDispatchContext,
        message: ZLinkMessage,
    ): ZLinkKotlinSubmissionCall
}

interface ZLinkKotlinBoundSession {
    fun send(message: Any): ZLinkKotlinMessageSendCall
}

interface ZLinkKotlinWorkerCall<T> {
    fun submit_sync(): T

    suspend fun await(): T

    suspend fun yield(): T
}
