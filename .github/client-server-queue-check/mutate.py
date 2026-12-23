# mutate.py <name> <cpp root>: puts one rejected rule back into the product. Prints "<suite> <gtest filter>" of the tests that must fail.
import sys

name, root = sys.argv[1], sys.argv[2] + "/framework/src/runtime/"
public = "../../include/zlink/framework/contracts/"
queue = "client_server/client_server_dispatch_queue.cpp"
jobs = "dispatch/application_job_queue.hpp"


def edit(path, old, new):
    text = open(root + path, encoding="utf8").read()
    assert text.count(old) == 1, (name, path, text.count(old))
    open(root + path, "w", encoding="utf8").write(text.replace(old, new))


blocked = "client_server_server_queue ClientServerServerQueue.BlockedHandlerDoesNotHoldRecordsOfItsBatch"
if name == "no-successor":  # an entered drain does not schedule the next one
    edit(queue, "        if (entering_drain)\n            notify = take_ready_locked ();\n", "")
    print(blocked)
elif name == "batch-claim":  # one worker takes several records before it runs the first
    edit("channels/channel_host_service.cpp",
         "                auto claimed = queue.try_pop (entering);\n                if (!claimed)\n                    break;\n",
         "                std::vector<client_server::client_server_dispatch_queue_t::active_record_t> several;\n"
         "                while (several.size () < 16) {\n"
         "                    auto one = queue.try_pop (entering && several.empty ());\n"
         "                    if (!one)\n                        break;\n"
         "                    several.push_back (std::move (*one));\n                }\n"
         "                if (several.empty ())\n                    break;\n"
         "                for (std::size_t i = 0; i + 1 < several.size (); ++i)\n"
         "                    dispatch_application (std::move (several[i]));\n"
         "                auto claimed = std::make_optional (std::move (several.back ()));\n")
    print(blocked)
elif name == "late-permit-manual":  # a finished dispatch keeps the permit of a handler that never entered
    edit("channels/channel_packet_dispatcher.cpp", "        permit.release_without_handler ();\n", "")
    print("handler_entry_permit ClientServerNoFilter/ChannelEntryPermit.ReturnsOnceBeforeOutcomeIsPublished/ClientServerNoFilterHandlerMissing*")
elif name == "late-permit-store":
    edit("client_server/client_server_location_runtime_dispatch.cpp",
         "        // Still owned here only when no handler invocation took it over.\n        record.permit.release_without_handler ();\n", "")
    print("client_server_server_queue ClientServerServerQueue.StorePathReturnsUnenteredPermitBeforeReply")
elif name == "no-refill":  # a waited rotation keeps the budget of the first return
    edit(jobs, "                supply->add (queue.try_reserve_supply_batch (requested - supply->size ()));\n", "                (void) supply->size ();\n")
    print("application_job_queue ApplicationJobQueue.WaitedRotationAlsoTakesPermitsReturnedBeforeItStarts:ApplicationJobQueue.FilledRotationPausesAndResumesReceiveFlow")
elif name == "inline-shared":  # a type that needs shared ownership is built in the inline slot
    edit(public + "configuration/services.hpp", " && !shared_from_this_instance<T>) {", ") {")
    print("dispatch_instance DispatchInstance.SharedFromThisWorksInsideAHandler")
elif name == "thread-slice":  # the next decoding on the thread takes the payload position, whatever it decodes
    edit(public + "codecs/serializer.hpp", "inline std::span<const std::byte>\ninbound_payload_bytes (",
         "inline std::optional<payload_slice_t> &slice_of_this_thread () noexcept\n{\n"
         "    static thread_local std::optional<payload_slice_t> value;\n    return value;\n}\n"
         "inline std::span<const std::byte>\ninbound_payload_bytes (")
    edit(public + "codecs/serializer.hpp",
         "const std::optional<payload_slice_t> &payload)\n{\n",
         "const std::optional<payload_slice_t> &)\n{\n"
         "    const auto payload = std::exchange (slice_of_this_thread (), std::nullopt);\n")
    edit(public + "codecs/serializer.hpp", "encoded_payload_from_raw (message), content_type);",
         "encoded_payload_from_raw (inbound_payload_bytes (message, std::nullopt)), content_type);")
    edit("channels/channel_packet_dispatcher.cpp", "            inbound.payload = payload;\n",
         "            slice_of_this_thread () = payload;\n")
    print("dispatch_instance DispatchInstance.ConstructorMayDecodeAnotherMessage")
elif name == "dead-pool":  # a scope that closes after the pool of its thread still uses that pool
    edit("configuration/services.cpp", "~scope_state_pool_t () noexcept { scope_pool_ended = true; }",
         "~scope_state_pool_t () noexcept {}")
    print("dispatch_instance DispatchInstance.ScopeMayCloseAfterThePoolOfItsThread")
else:
    sys.exit("unknown rule " + name)
