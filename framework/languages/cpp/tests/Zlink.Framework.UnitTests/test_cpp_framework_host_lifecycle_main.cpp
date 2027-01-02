/* SPDX-License-Identifier: Elastic-2.0 */

#include "host_lifecycle_tests.hpp"
#include <zlink/framework/contracts/dispatch/request_task.hpp>
#include <cstdlib>
#include <iostream>
#include <string_view>

int main (int argc, char **argv)
{
    using namespace zlink::framework::test::host_lifecycle;
    zlink::framework::completion_owner_t completion_owner;
    if (argc == 2 && std::string_view (argv[1]) == "relocation-missing-source")
        return verify_relocated_actor_follow_and_shutdown (false, true) ? EXIT_SUCCESS
                                                                        : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "relocated-actor-shutdown")
        return verify_relocated_actor_follow_and_shutdown () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "relocated-aggregate-shutdown")
        return verify_relocated_actor_follow_and_shutdown (true) ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "relocation-closed-admission")
        return verify_relocation_closed_admission_is_store_unavailable () ? EXIT_SUCCESS
                                                                          : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "relocation-serving-rollback-failure")
        return verify_relocation_serving_rollback_failure_force_stops_host () ? EXIT_SUCCESS
                                                                              : EXIT_FAILURE;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (argc == 2 && std::string_view (argv[1]) == "host-relocation-section-fourteen-cleanup")
        return verify_application_signaled_relocation (true, true, true) ? EXIT_SUCCESS
                                                                         : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "host-relocation-section-fourteen")
        return verify_application_signaled_relocation (true, true) ? EXIT_SUCCESS : EXIT_FAILURE;
#endif
    if (argc == 2 && std::string_view (argv[1]) == "accepted-source-shutdown")
        return verify_application_signaled_relocation (true) ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "application-signaled-relocation")
        return verify_application_signaled_relocation () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "stopped-host-rerun")
        return verify_deferred_framework_apply_preserves_hosted_service_order () ? EXIT_SUCCESS
                                                                                 : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "mesh-discovery-stop")
        return verify_mesh_discovery_stop_wakes_polling_waits () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "no-mesh-target-version")
        return verify_host_without_mesh_validates_target_version () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "degraded-host-relocation")
        return verify_degraded_host_blocks_and_resumes_relocation () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "retry-host-relocation")
        return verify_relocation_retry_after_target_unavailable () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "retry-per-actor-shell-relocation")
        return verify_relocation_retry_after_target_unavailable (true) ? EXIT_SUCCESS
                                                                       : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "empty-host-relocation")
        return verify_host_relocation_needs_target_only_for_units () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "relocation-target-eligibility")
        return verify_relocation_target_eligibility_applies_full_narrowing () ? EXIT_SUCCESS
                                                                              : EXIT_FAILURE;

    if (argc == 2 && std::string_view (argv[1]) == "relocation-topology")
        return verify_relocation_topology ();

    if (const char *iterations = std::getenv ("ZLINK_CPP_FIRST_ACTOR_REQUEST_ITERATIONS")) {
        return verify_first_request_after_remote_actor_create (std::atoi (iterations))
                 ? EXIT_SUCCESS
                 : EXIT_FAILURE;
    }

    const auto run_stage = [] (const char *name, bool ok) {
        if (!ok)
            std::cerr << "host_lifecycle stage failed: " << name << '\n';
        return ok;
    };
    if (!run_stage ("degraded_host_republishes_descriptor_after_owner_claim",
                    verify_degraded_host_republishes_descriptor_after_owner_claim ()))
        return EXIT_FAILURE;
    if (!run_stage ("degraded_host_blocks_and_resumes_relocation",
                    verify_degraded_host_blocks_and_resumes_relocation ()))
        return EXIT_FAILURE;
    if (!run_stage ("deferred_framework_apply_preserves_hosted_service_order",
                    verify_deferred_framework_apply_preserves_hosted_service_order ()))
        return EXIT_FAILURE;
    if (!run_stage ("object_store_configuration_preflight",
                    verify_object_store_configuration_preflight ()))
        return EXIT_FAILURE;
    if (!run_stage ("relocation_target_eligibility_applies_full_narrowing",
                    verify_relocation_target_eligibility_applies_full_narrowing ()))
        return EXIT_FAILURE;
    if (!run_stage ("remote_actor_create_target_owns_completion",
                    verify_remote_actor_create_target_owns_completion ()))
        return EXIT_FAILURE;
    if (!run_stage ("first_request_after_remote_actor_create",
                    verify_first_request_after_remote_actor_create (5)))
        return EXIT_FAILURE;
    if (!run_stage ("mesh_discovery_stop_wakes_polling_waits",
                    verify_mesh_discovery_stop_wakes_polling_waits ()))
        return EXIT_FAILURE;
    if (!run_stage ("host_without_mesh_validates_target_version",
                    verify_host_without_mesh_validates_target_version ()))
        return EXIT_FAILURE;
    if (!run_stage ("host_relocation_needs_target_only_for_units",
                    verify_host_relocation_needs_target_only_for_units ()))
        return EXIT_FAILURE;
    if (!run_stage ("relocation_retry_after_target_unavailable",
                    verify_relocation_retry_after_target_unavailable ()))
        return EXIT_FAILURE;
    if (!run_stage ("relocation_retry_after_target_unavailable_per_actor",
                    verify_relocation_retry_after_target_unavailable (true)))
        return EXIT_FAILURE;
    if (!run_stage ("relocating_status_closes_admission",
                    verify_relocating_status_closes_admission ()))
        return EXIT_FAILURE;
    if (!run_stage ("relocation_join_ignores_deadline", verify_relocation_join_ignores_deadline ()))
        return EXIT_FAILURE;
    if (!run_stage ("relocation_reject_reports_requested_target",
                    verify_relocation_reject_reports_requested_target ()))
        return EXIT_FAILURE;
    if (!run_stage ("relocation_closed_admission_is_store_unavailable",
                    verify_relocation_closed_admission_is_store_unavailable ()))
        return EXIT_FAILURE;
    if (!run_stage ("relocation_serving_rollback_failure_force_stops_host",
                    verify_relocation_serving_rollback_failure_force_stops_host ()))
        return EXIT_FAILURE;
    if (
      !run_stage (
        "relocation_publish_failure_keeps_admission_closed_until_serving_rollback",
        verify_relocation_publish_failure_keeps_admission_closed_until_serving_rollback_confirmed ()))
        return EXIT_FAILURE;
    if (!run_stage ("relocation_publish_and_rollback_failure_returns_relocation_failed",
                    verify_relocation_publish_and_rollback_failure_returns_relocation_failed ()))
        return EXIT_FAILURE;
    if (!run_stage ("application_signaled_relocation",
                    verify_application_signaled_relocation (true)))
        return EXIT_FAILURE;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (!run_stage (
          "relocation_shutdown_during_complete_cleanup",
          verify_relocation_shutdown_during_complete_cleanup_returns_shutdown_requested ()))
        return EXIT_FAILURE;
    if (!run_stage (
          "relocation_rollback_failure_external_shutdown_before_post_finish",
          verify_relocation_rollback_failure_external_shutdown_before_post_finish_force_stops ()))
        return EXIT_FAILURE;
    if (!run_stage ("application_signaled_relocation_section14",
                    verify_application_signaled_relocation (true, true))
        || !run_stage ("application_signaled_relocation_section14_cleanup",
                       verify_application_signaled_relocation (true, true, true)))
        return EXIT_FAILURE;
#endif
    if (!run_stage ("relocation_topology", verify_relocation_topology () == EXIT_SUCCESS))
        return EXIT_FAILURE;
    if (!run_stage ("shutdown_termination", verify_shutdown_termination () == EXIT_SUCCESS))
        return EXIT_FAILURE;
    return EXIT_SUCCESS;
}
