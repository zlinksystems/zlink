/* SPDX-License-Identifier: Apache-2.0 */

#include "ZLinkStreamConnector.h"

#include <zlink/stream_connector.hpp>

#if __has_include("CoreMinimal.h")
#include "UObject/WeakObjectPtr.h"
#endif

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>
#include <deque>
#include <variant>
#include <type_traits>
#if !__has_include("CoreMinimal.h")
#include <iostream>
#endif

namespace UE::ZLinkStreamConnector::Private
{

static_assert (static_cast<int> (zlink::stream_connector::error_code_t::disconnected)
                 == static_cast<int> (EZLinkStreamErrorCode::Disconnected)
               && static_cast<int> (zlink::stream_connector::error_code_t::configuration_error)
                    == static_cast<int> (EZLinkStreamErrorCode::ConfigurationError)
               && static_cast<int> (zlink::stream_connector::error_code_t::validation_failed)
                    == static_cast<int> (EZLinkStreamErrorCode::ValidationFailed)
               && static_cast<int> (zlink::stream_connector::error_code_t::request_timeout)
                    == static_cast<int> (EZLinkStreamErrorCode::RequestTimeout)
               && static_cast<int> (zlink::stream_connector::error_code_t::connect_timeout)
                    == static_cast<int> (EZLinkStreamErrorCode::ConnectTimeout)
               && static_cast<int> (zlink::stream_connector::error_code_t::frame_decode_failed)
                    == static_cast<int> (EZLinkStreamErrorCode::FrameDecodeFailed)
               && static_cast<int> (zlink::stream_connector::error_code_t::send_failed)
                    == static_cast<int> (EZLinkStreamErrorCode::SendFailed)
               && static_cast<int> (zlink::stream_connector::error_code_t::compression_failed)
                    == static_cast<int> (EZLinkStreamErrorCode::CompressionFailed)
               && static_cast<int> (zlink::stream_connector::error_code_t::tls_validation_failed)
                    == static_cast<int> (EZLinkStreamErrorCode::TlsValidationFailed)
               && static_cast<int> (zlink::stream_connector::error_code_t::decompression_failed)
                    == static_cast<int> (EZLinkStreamErrorCode::DecompressionFailed)
               && static_cast<int> (zlink::stream_connector::error_code_t::user_callback_failed)
                    == static_cast<int> (EZLinkStreamErrorCode::UserCallbackFailed)
               && static_cast<int> (zlink::stream_connector::error_code_t::remote_error)
                    == static_cast<int> (EZLinkStreamErrorCode::RemoteError));

namespace
{

void LogCallbackException (const char *Message)
{
#if __has_include("CoreMinimal.h")
    UE_LOG (LogTemp, Error, TEXT ("ZLink stream connector callback failed: %s"),
            UTF8_TO_TCHAR (Message));
#else
    std::cerr << "ZLink stream connector callback failed: " << Message << '\n';
#endif
}

template <typename Callback> void InvokeCallback (Callback &&Call)
{
#if ZLINK_HAS_EXCEPTIONS
    try {
        Call ();
    }
    catch (const std::exception &error) {
        LogCallbackException (error.what ());
    }
    catch (...) {
        LogCallbackException ("unknown exception");
    }
#else
    Call ();
#endif
}

std::string to_utf8 (const FString &value)
{
#if __has_include("CoreMinimal.h")
    const FTCHARToUTF8 converted (*value);
    return std::string (converted.Get (), converted.Get () + converted.Length ());
#else
    return value;
#endif
}

FString from_utf8 (const std::string &value)
{
#if __has_include("CoreMinimal.h")
    return FString (UTF8_TO_TCHAR (value.c_str ()));
#else
    return value;
#endif
}

FName to_name (const std::string &value)
{
#if __has_include("CoreMinimal.h")
    return FName (UTF8_TO_TCHAR (value.c_str ()));
#else
    return value;
#endif
}

zlink::stream_connector::metadata_t to_metadata (const TMap<FString, FString> &metadata)
{
    zlink::stream_connector::metadata_t converted;
#if __has_include("CoreMinimal.h")
    for (const auto &entry : metadata) {
        converted.with (to_utf8 (entry.Key), to_utf8 (entry.Value));
    }
#else
    for (const auto &entry : metadata) {
        converted.with (entry.first, entry.second);
    }
#endif
    return converted;
}

std::vector<std::uint8_t> to_payload (const FString &json)
{
    const auto bytes = to_utf8 (json);
    return {bytes.begin (), bytes.end ()};
}

EZLinkStreamConnectionState to_unreal_state (zlink::stream_connector::connection_state_t state)
{
    switch (state) {
        case zlink::stream_connector::connection_state_t::connecting:
            return EZLinkStreamConnectionState::Connecting;
        case zlink::stream_connector::connection_state_t::connected:
            return EZLinkStreamConnectionState::Connected;
        case zlink::stream_connector::connection_state_t::reconnecting:
            return EZLinkStreamConnectionState::Reconnecting;
        case zlink::stream_connector::connection_state_t::disconnected:
            return EZLinkStreamConnectionState::Disconnected;
        case zlink::stream_connector::connection_state_t::closed:
            return EZLinkStreamConnectionState::Closed;
        case zlink::stream_connector::connection_state_t::created:
        default:
            return EZLinkStreamConnectionState::Created;
    }
}

} // namespace

class FZLinkStreamConnectorRuntime
{
  public:
    explicit FZLinkStreamConnectorRuntime (UZLinkStreamConnector &Owner) :
#if __has_include("CoreMinimal.h")
        Pending (std::make_shared<pending_state_t> (&Owner))
#else
        Pending (std::make_shared<pending_state_t> (&Owner))
#endif
    {
    }

    void DetachOwner ()
    {
        {
            std::lock_guard<std::mutex> lock (Hooks->Mutex);
            Hooks->Sending.clear ();
            Hooks->Reply.clear ();
        }
        PacketSubscriptions.clear ();
        StateSubscription.unsubscribe ();
        Connector.close ();
        std::lock_guard<std::mutex> lock (Pending->Mutex);
#if __has_include("CoreMinimal.h")
        Pending->Owner.Reset ();
#else
        Pending->Owner = nullptr;
#endif
        Pending->CancelCallbacks = true;
        Pending->Callbacks.clear ();
    }

    void Connect (const FString &Endpoint, const FZLinkStreamConnectOptions &Options)
    {
        std::lock_guard<std::mutex> hook_lock (Hooks->Mutex);
        for (auto &subscription : PacketSubscriptions) {
            subscription.second.Handle.unsubscribe ();
        }
        StateSubscription.unsubscribe ();
        Connector.close ();
        while (Connector.pending_dispatch_count () > 0) {
            Connector.dispatch ();
        }
        for (auto &[id, entry] : Hooks->Sending) {
            entry.Subscription.unsubscribe ();
        }
        for (auto &[id, entry] : Hooks->Reply) {
            entry.Subscription.unsubscribe ();
        }
        {
            std::lock_guard<std::mutex> lock (Pending->Mutex);
            Pending->CancelCallbacks = false;
            std::erase_if (Pending->Callbacks, [] (const auto &callback) {
                return std::holds_alternative<pending_packet_t> (callback)
                       || std::holds_alternative<EZLinkStreamConnectionState> (callback);
            });
        }
        zlink::stream_connector::connector_options_t options;
        options.endpoint = to_utf8 (Endpoint);
        options.ca_certificate_path = to_utf8 (Options.CaCertificatePath);
        options.server_name = to_utf8 (Options.ServerName);
        options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::manual;
        Connector = zlink::stream_connector::connector_factory_t::create (std::move (options));
        for (auto &[id, entry] : Hooks->Sending) {
            entry.Subscription = RegisterSending (entry.Callback);
        }
        for (auto &[id, entry] : Hooks->Reply) {
            entry.Subscription = RegisterReply (id);
        }
        for (auto &subscription : PacketSubscriptions) {
            subscription.second.Handle = RegisterPacket (subscription.first);
        }
        auto pending = Pending;
        /* stream-connector §7: the handle owns the registration, so it is kept
         * for as long as the runtime needs the handler. */
        StateSubscription = Connector.on_connection_state_changed (
          [pending] (const zlink::stream_connector::connection_state_changed_t &event) {
              EnqueueState (pending, to_unreal_state (event.current));
          });

        (void) Connector.connect ();
    }

    void Close ()
    {
        PacketSubscriptions.clear ();
        Connector.close ();
        {
            std::lock_guard<std::mutex> lock (Pending->Mutex);
            Pending->CancelCallbacks = true;
            std::erase_if (Pending->Callbacks, [] (const auto &callback) {
                return std::holds_alternative<pending_packet_t> (callback);
            });
        }
    }

    FZLinkStreamSubscriptionHandle On (const FName &PacketName,
                                       TFunction<void (const FZLinkStreamPacket &)> Callback)
    {
#if __has_include("CoreMinimal.h")
        const auto name = to_utf8 (PacketName.ToString ());
#else
        const auto name = to_utf8 (PacketName);
#endif
        const auto id = NextSubscriptionId++;
        auto &subscription = PacketSubscriptions.emplace (id, subscription_entry_t{}).first->second;
        subscription.Name = name;
        subscription.Callback =
          std::make_shared<TFunction<void (const FZLinkStreamPacket &)>> (std::move (Callback));
        if (!Connector.options ().endpoint.empty ()) {
            subscription.Handle = RegisterPacket (id);
        }
        return {id};
    }

    void Unsubscribe (FZLinkStreamSubscriptionHandle Handle)
    {
        PacketSubscriptions.erase (Handle.Id);
        std::lock_guard<std::mutex> lock (Hooks->Mutex);
        Hooks->Sending.erase (Handle.Id);
        Hooks->Reply.erase (Handle.Id);
    }

    zlink::stream_connector::subscription_t RegisterPacket (int32 id)
    {
        auto pending = Pending;
        return Connector.on<zlink::stream_connector::packet_t> (
          PacketSubscriptions.at (id).Name,
          [pending, id] (
            const zlink::stream_connector::message_t<zlink::stream_connector::packet_t> &message) {
              FZLinkStreamPacket packet = ToUnrealPacket (message.payload);
#if __has_include("CoreMinimal.h")
              packet.PacketName = FName (UTF8_TO_TCHAR (message.packet_name.c_str ()));
#else
              packet.PacketName = message.packet_name;
#endif
              std::lock_guard<std::mutex> lock (pending->Mutex);
              if (!pending->CancelCallbacks) {
                  pending->Callbacks.emplace_back (pending_packet_t{id, std::move (packet)});
              }
          });
    }

    void SendJson (const FName &PacketName, const FString &JsonPayload)
    {
        SendJson (PacketName, JsonPayload, FZLinkStreamSendOptions{});
    }

    void SendJson (const FName &PacketName,
                   const FString &JsonPayload,
                   const FZLinkStreamSendOptions &Options)
    {
        auto call = Connector.send (MakePacket (PacketName, JsonPayload, Options));
        if (Options.bCompress) {
            call.compress ();
        }
        call.submit ();
    }

    void RequestJson (const FName &PacketName,
                      const FString &JsonPayload,
                      float TimeoutSeconds,
                      TFunction<void (const FZLinkStreamRequestResult &)> Callback)
    {
        RequestJson (PacketName, JsonPayload, TimeoutSeconds, FZLinkStreamSendOptions{},
                     std::move (Callback));
    }

    void RequestJson (const FName &PacketName,
                      const FString &JsonPayload,
                      float TimeoutSeconds,
                      const FZLinkStreamSendOptions &Options,
                      TFunction<void (const FZLinkStreamRequestResult &)> Callback)
    {
        auto request = Connector.request (MakePacket (PacketName, JsonPayload, Options));
        request.timeout (std::chrono::milliseconds (
          std::max (1, static_cast<int> (TimeoutSeconds * static_cast<float> (std::milli::den)))));
        if (Options.bCompress) {
            request.compress ();
        }
        auto pending = Pending;
        auto completion = std::make_shared<request_callback_t> (std::move (Callback));
        request.submit<std::vector<std::uint8_t>> (
          [pending,
           completion] (zlink::stream_connector::result_t<std::vector<std::uint8_t>> result) {
              FZLinkStreamRequestResult completed;
              completed.bSuccess = static_cast<bool> (result);
              if (result) {
                  zlink::stream_connector::packet_t reply;
                  reply.payload = std::move (result.value ());
                  completed.Packet = ToUnrealPacket (reply);
              } else if (result.error ()) {
                  completed.ErrorCode = static_cast<int32> (result.error ()->code);
#if __has_include("CoreMinimal.h")
                  completed.ErrorMessage = UTF8_TO_TCHAR (result.error ()->message.c_str ());
#else
                  completed.ErrorMessage = result.error ()->message;
#endif
              }
              std::lock_guard<std::mutex> lock (pending->Mutex);
              pending->Callbacks.emplace_back (
                pending_request_t{std::move (completion), std::move (completed)});
          });
    }

    void Dispatch ()
    {
        Connector.dispatch ();
        std::deque<pending_callback_t> callbacks;
        bool cancel_callbacks = false;
        UZLinkStreamConnector *owner = nullptr;
        {
            std::lock_guard<std::mutex> lock (Pending->Mutex);
            owner = Owner ();
            cancel_callbacks = Pending->CancelCallbacks;
            callbacks.swap (Pending->Callbacks);
        }
        if (!owner) {
            return;
        }
        // Preserve core callback registration order through main thread delivery.
        for (auto &callback : callbacks) {
            std::visit (
              [&] (auto &event) {
                  using event_t = std::decay_t<decltype (event)>;
                  if constexpr (std::is_same_v<event_t, EZLinkStreamConnectionState>) {
                      InvokeCallback ([&] { owner->OnConnectionStateChanged.Broadcast (event); });
                  } else if constexpr (std::is_same_v<event_t, pending_reply_t>) {
                      std::shared_ptr<TFunction<void (const FZLinkStreamReplyReceivedContext &)>>
                        hook;
                      {
                          std::lock_guard<std::mutex> lock (Hooks->Mutex);
                          const auto entry = Hooks->Reply.find (event.first);
                          if (entry != Hooks->Reply.end ()) {
                              hook = entry->second.Callback;
                          }
                      }
                      if (hook) {
                          InvokeCallback ([&] { (*hook) (event.second); });
                      }
                  } else if constexpr (std::is_same_v<event_t, pending_packet_t>) {
                      const auto found = PacketSubscriptions.find (event.first);
                      if (!cancel_callbacks && found != PacketSubscriptions.end ()) {
                          auto handler = found->second.Callback;
                          if (handler && *handler) {
                              InvokeCallback ([&] { (*handler) (event.second); });
                          }
                      }
                  } else {
                      if (*event.first) {
                          InvokeCallback ([&] { (*event.first) (event.second); });
                      }
                  }
              },
              callback);
        }
    }

    bool IsConnected () const { return Connector.is_connected (); }

    int PendingDispatchCount () const
    {
        std::size_t local_count = 0;
        {
            std::lock_guard<std::mutex> lock (Pending->Mutex);
            local_count = Pending->Callbacks.size ();
        }
        return static_cast<int> (local_count + Connector.pending_dispatch_count ());
    }

    EZLinkStreamConnectionState LastState () const { return to_unreal_state (Connector.state ()); }

    FZLinkStreamSubscriptionHandle
    OnRequestSending (TFunction<void (FZLinkStreamRequestSendingContext &)> Callback)
    {
        std::lock_guard<std::mutex> lock (Hooks->Mutex);
        const auto id = NextSubscriptionId++;
        auto wrapped = std::make_shared<TFunction<void (FZLinkStreamRequestSendingContext &)>> (
          std::move (Callback));
        Hooks->Sending.emplace (id, sending_entry_t{wrapped, RegisterSending (wrapped)});
        return {id};
    }

    FZLinkStreamSubscriptionHandle
    OnReplyReceived (TFunction<void (const FZLinkStreamReplyReceivedContext &)> Callback)
    {
        std::lock_guard<std::mutex> lock (Hooks->Mutex);
        const auto id = NextSubscriptionId++;
        auto wrapped =
          std::make_shared<TFunction<void (const FZLinkStreamReplyReceivedContext &)>> (
            std::move (Callback));
        Hooks->Reply.emplace (id, reply_entry_t{wrapped, RegisterReply (id)});
        return {id};
    }

  private:
    friend struct unreal_stream_connector_test_access_t;

    struct sending_entry_t
    {
        std::shared_ptr<TFunction<void (FZLinkStreamRequestSendingContext &)>> Callback;
        zlink::stream_connector::subscription_t Subscription;
    };
    struct reply_entry_t
    {
        std::shared_ptr<TFunction<void (const FZLinkStreamReplyReceivedContext &)>> Callback;
        zlink::stream_connector::subscription_t Subscription;
    };
    struct hook_state_t
    {
        std::mutex Mutex;
        std::map<int32, sending_entry_t> Sending;
        std::map<int32, reply_entry_t> Reply;
    };

    zlink::stream_connector::subscription_t RegisterSending (
      const std::shared_ptr<TFunction<void (FZLinkStreamRequestSendingContext &)>> &callback)
    {
        return Connector.on_request_sending (
          [callback] (zlink::stream_connector::request_sending_context_t &source) {
              FZLinkStreamRequestSendingContext context;
              context.RequestPacketName = to_name (source.request_packet_name);
              context.bHasActorId = source.actor_id.has_value ();
              if (source.actor_id) {
                  context.ActorId = from_utf8 (*source.actor_id);
              }
              InvokeCallback ([&] { (*callback) (context); });
#if __has_include("CoreMinimal.h")
              for (const auto &entry : context.Metadata) {
                  source.set_metadata (to_utf8 (entry.Key), to_utf8 (entry.Value));
              }
#else
              for (const auto &entry : context.Metadata) {
                  source.set_metadata (entry.first, entry.second);
              }
#endif
          });
    }

    zlink::stream_connector::subscription_t RegisterReply (int32 id)
    {
        auto pending = Pending;
        return Connector.on_reply_received (
          [pending, id] (const zlink::stream_connector::reply_received_context_t &source) {
              FZLinkStreamReplyReceivedContext context;
              context.RequestPacketName = to_name (source.request_packet_name);
              context.bHasActorId = source.actor_id.has_value ();
              if (source.actor_id) {
                  context.ActorId = from_utf8 (*source.actor_id);
              }
              context.bSucceeded = source.succeeded;
              context.bHasReply = source.reply.has_value ();
              if (source.reply) {
                  context.Reply = ToUnrealPacket (*source.reply);
              }
              context.bHasError = source.error.has_value ();
              if (source.error) {
                  context.ErrorCode = static_cast<EZLinkStreamErrorCode> (source.error->code);
                  context.ErrorMessage = from_utf8 (source.error->message);
              }
              context.ElapsedMilliseconds = source.elapsed.count ();
              std::lock_guard<std::mutex> lock (pending->Mutex);
#if __has_include("CoreMinimal.h")
              if (pending->Owner.IsValid ()) {
#else
              if (pending->Owner) {
#endif
                  pending->Callbacks.emplace_back (pending_reply_t{id, std::move (context)});
              }
          });
    }

    using request_callback_t = TFunction<void (const FZLinkStreamRequestResult &)>;

    struct subscription_entry_t
    {
        std::string Name;
        std::shared_ptr<TFunction<void (const FZLinkStreamPacket &)>> Callback;
        zlink::stream_connector::subscription_t Handle;
    };
    zlink::stream_connector::packet_t MakePacket (const FName &PacketName,
                                                  const FString &JsonPayload,
                                                  const FZLinkStreamSendOptions &Options)
    {
        zlink::stream_connector::packet_t packet;
#if __has_include("CoreMinimal.h")
        packet.name = to_utf8 (PacketName.ToString ());
#else
        packet.name = PacketName;
#endif
        packet.codec = zlink::stream_connector::codec_t::json;
        packet.metadata = to_metadata (Options.Metadata);
        packet.payload = to_payload (JsonPayload);
        return packet;
    }

    static FZLinkStreamPacket ToUnrealPacket (const zlink::stream_connector::packet_t &packet)
    {
        FZLinkStreamPacket converted;
#if __has_include("CoreMinimal.h")
        converted.PacketName = FName (UTF8_TO_TCHAR (packet.name.c_str ()));
#else
        converted.PacketName = packet.name;
#endif
        const auto &payload = packet.payload;
#if __has_include("CoreMinimal.h")
        if (!payload.empty ()) {
            converted.Payload.Append (reinterpret_cast<const uint8 *> (payload.data ()),
                                      static_cast<int32> (payload.size ()));
        }
#else
        converted.Payload.assign (payload.begin (), payload.end ());
#endif
#if __has_include("CoreMinimal.h")
        for (const auto &entry : packet.metadata.values) {
            converted.Metadata.Add (FString (UTF8_TO_TCHAR (entry.first.c_str ())),
                                    FString (UTF8_TO_TCHAR (entry.second.c_str ())));
        }
#else
        for (const auto &entry : packet.metadata.values) {
            converted.Metadata.emplace (entry.first, entry.second);
        }
#endif
        converted.bCompressed = false;
        return converted;
    }

    using pending_packet_t = std::pair<int32, FZLinkStreamPacket>;
    using pending_request_t =
      std::pair<std::shared_ptr<request_callback_t>, FZLinkStreamRequestResult>;
    using pending_reply_t = std::pair<int32, FZLinkStreamReplyReceivedContext>;
    using pending_callback_t = std::
      variant<EZLinkStreamConnectionState, pending_packet_t, pending_request_t, pending_reply_t>;

    struct pending_state_t
    {
#if __has_include("CoreMinimal.h")
        explicit pending_state_t (UZLinkStreamConnector *owner) : Owner (owner) {}
        TWeakObjectPtr<UZLinkStreamConnector> Owner;
#else
        explicit pending_state_t (UZLinkStreamConnector *owner) : Owner (owner) {}
        UZLinkStreamConnector *Owner;
#endif
        mutable std::mutex Mutex;
        bool CancelCallbacks = false;
        std::deque<pending_callback_t> Callbacks;
    };

    static void EnqueueState (const std::shared_ptr<pending_state_t> &PendingState,
                              EZLinkStreamConnectionState State)
    {
        std::lock_guard<std::mutex> lock (PendingState->Mutex);
        PendingState->Callbacks.emplace_back (State);
    }

    UZLinkStreamConnector *Owner () const
    {
#if __has_include("CoreMinimal.h")
        return Pending->Owner.Get ();
#else
        return Pending->Owner;
#endif
    }

    zlink::stream_connector::connector_t Connector;
    zlink::stream_connector::subscription_t StateSubscription;
    std::map<int32, subscription_entry_t> PacketSubscriptions;
    int32 NextSubscriptionId = 1;
    std::shared_ptr<pending_state_t> Pending;
    std::shared_ptr<hook_state_t> Hooks = std::make_shared<hook_state_t> ();
};

} // namespace UE::ZLinkStreamConnector::Private

UZLinkStreamConnector::UZLinkStreamConnector () :
    _runtime (
      std::make_unique<UE::ZLinkStreamConnector::Private::FZLinkStreamConnectorRuntime> (*this))
{
}

UZLinkStreamConnector::~UZLinkStreamConnector ()
{
    if (_runtime) {
        _runtime->DetachOwner ();
    }
}

void UZLinkStreamConnector::Connect (const FString &Endpoint)
{
    ConnectWithOptions (Endpoint, {});
}

void UZLinkStreamConnector::ConnectWithOptions (const FString &Endpoint,
                                                const FZLinkStreamConnectOptions &Options)
{
    _runtime->Connect (Endpoint, Options);
}

void UZLinkStreamConnector::Close ()
{
    _runtime->Close ();
}

FZLinkStreamSubscriptionHandle UZLinkStreamConnector::On (FName PacketName,
                                                          FZLinkStreamPacketDelegate Delegate)
{
    return On (PacketName,
               [Delegate] (const FZLinkStreamPacket &Packet) { Delegate.ExecuteIfBound (Packet); });
}

FZLinkStreamSubscriptionHandle
UZLinkStreamConnector::On (FName PacketName, TFunction<void (const FZLinkStreamPacket &)> Callback)
{
    return _runtime->On (PacketName, std::move (Callback));
}

void UZLinkStreamConnector::Unsubscribe (FZLinkStreamSubscriptionHandle Handle)
{
    _runtime->Unsubscribe (Handle);
}

void UZLinkStreamConnector::SendJson (FName PacketName, const FString &JsonPayload)
{
    _runtime->SendJson (PacketName, JsonPayload);
}

void UZLinkStreamConnector::SendJsonWithOptions (FName PacketName,
                                                 const FString &JsonPayload,
                                                 const FZLinkStreamSendOptions &Options)
{
    _runtime->SendJson (PacketName, JsonPayload, Options);
}

void UZLinkStreamConnector::RequestJson (FName PacketName,
                                         const FString &JsonPayload,
                                         float TimeoutSeconds,
                                         FZLinkStreamRequestDelegate OnCompleted)
{
    RequestJson (PacketName, JsonPayload, TimeoutSeconds,
                 [OnCompleted] (const FZLinkStreamRequestResult &Result) {
                     OnCompleted.ExecuteIfBound (Result);
                 });
}

void UZLinkStreamConnector::RequestJson (
  FName PacketName,
  const FString &JsonPayload,
  float TimeoutSeconds,
  TFunction<void (const FZLinkStreamRequestResult &)> OnCompleted)
{
    _runtime->RequestJson (PacketName, JsonPayload, TimeoutSeconds, std::move (OnCompleted));
}

void UZLinkStreamConnector::RequestJsonWithOptions (FName PacketName,
                                                    const FString &JsonPayload,
                                                    float TimeoutSeconds,
                                                    const FZLinkStreamSendOptions &Options,
                                                    FZLinkStreamRequestDelegate OnCompleted)
{
    RequestJsonWithOptions (PacketName, JsonPayload, TimeoutSeconds, Options,
                            [OnCompleted] (const FZLinkStreamRequestResult &Result) {
                                OnCompleted.ExecuteIfBound (Result);
                            });
}

void UZLinkStreamConnector::RequestJsonWithOptions (
  FName PacketName,
  const FString &JsonPayload,
  float TimeoutSeconds,
  const FZLinkStreamSendOptions &Options,
  TFunction<void (const FZLinkStreamRequestResult &)> OnCompleted)
{
    _runtime->RequestJson (PacketName, JsonPayload, TimeoutSeconds, Options,
                           std::move (OnCompleted));
}

void UZLinkStreamConnector::Dispatch ()
{
    _runtime->Dispatch ();
}

void UZLinkStreamConnector::Tick (float)
{
    _runtime->Dispatch ();
}

void UZLinkStreamConnector::ShutdownForPie ()
{
    _runtime->Close ();
}

void UZLinkStreamConnector::ShutdownForMapUnload ()
{
    _runtime->Close ();
}

void UZLinkStreamConnector::ShutdownForGameInstanceShutdown ()
{
    _runtime->Close ();
}

bool UZLinkStreamConnector::IsConnected () const
{
    return const_cast<UE::ZLinkStreamConnector::Private::FZLinkStreamConnectorRuntime *> (
             _runtime.get ())
      ->IsConnected ();
}

int UZLinkStreamConnector::PendingDispatchCount () const
{
    return const_cast<UE::ZLinkStreamConnector::Private::FZLinkStreamConnectorRuntime *> (
             _runtime.get ())
      ->PendingDispatchCount ();
}

EZLinkStreamConnectionState UZLinkStreamConnector::LastState () const
{
    return const_cast<UE::ZLinkStreamConnector::Private::FZLinkStreamConnectorRuntime *> (
             _runtime.get ())
      ->LastState ();
}

FZLinkStreamSubscriptionHandle
UZLinkStreamConnector::OnRequestSending (FZLinkStreamRequestSendingDelegate Delegate)
{
    return OnRequestSending (
      [Delegate = std::move (Delegate)] (FZLinkStreamRequestSendingContext &Context) {
          Delegate.ExecuteIfBound (Context);
      });
}

FZLinkStreamSubscriptionHandle UZLinkStreamConnector::OnRequestSending (
  TFunction<void (FZLinkStreamRequestSendingContext &)> Callback)
{
    return _runtime->OnRequestSending (std::move (Callback));
}

FZLinkStreamSubscriptionHandle
UZLinkStreamConnector::OnReplyReceived (FZLinkStreamReplyReceivedDelegate Delegate)
{
    return OnReplyReceived (
      [Delegate = std::move (Delegate)] (const FZLinkStreamReplyReceivedContext &Context) {
          Delegate.ExecuteIfBound (Context);
      });
}

FZLinkStreamSubscriptionHandle UZLinkStreamConnector::OnReplyReceived (
  TFunction<void (const FZLinkStreamReplyReceivedContext &)> Callback)
{
    return _runtime->OnReplyReceived (std::move (Callback));
}
