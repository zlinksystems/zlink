package MyGame.e2e;

import MyGame.*;

import java.nio.file.Path;
import java.util.*;

public final class Program {
    private Program() {}

    public static void main(String[] args) throws Exception {
        boolean attach = args.length > 0 && args[0].equals("--attach");
        if (attach) args = Arrays.copyOfRange(args, 1, args.length);
        var root = Path.of("").toAbsolutePath().normalize();
        if (Arrays.equals(args, new String[] {"--check-structure"})) {
            Structure.check(root);
            return;
        }
        DomainChecks.run();
        if (Arrays.equals(args, new String[] {"--check-domain"})) return;
        Structure.check(root);
        Structure.require(
                args.length == 0 || (args.length == 2 && args[0].equals("--scenario")),
                "Use --scenario a,b");
        var requested =
                (args.length == 0 ? Names.SCENARIOS : List.of(args[1].split(",", -1)))
                        .stream().map(String::trim).map(Scenario::parse).toList();
        Structure.require(
                !requested.isEmpty() && new HashSet<>(requested).size() == requested.size(),
                "Invalid scenarios");
        var selected = Arrays.stream(Scenario.values()).filter(requested::contains).toList();
        var state = attach ? ServerHost.connection(root) : null;
        Structure.require(
                !attach || state != null, "The running server stopped before e2e could attach.");
        var scenarios = new ArrayList<>(selected);
        if (attach) {
            for (var scenario : selected) {
                String reason =
                        switch (scenario) {
                            case UPDATE -> "requires draining and replacing a play node";
                            default -> null;
                        };
                if (reason != null) {
                    scenarios.remove(scenario);
                    System.out.printf(
                            "Skipping %s: %s (isolated server required).%n", scenario.id(), reason);
                }
            }
        }
        var logs = RunLogs.create(root);
        int passed = 0;
        try {
            var nodes = new Nodes(root, logs);
            var shutdown =
                    new Thread(
                            () -> {
                                try {
                                    nodes.close();
                                } catch (Exception failure) {
                                    failure.printStackTrace(System.err);
                                }
                            },
                            "e2e-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdown);
            try (nodes) {
                if (!scenarios.isEmpty()) {
                    if (attach) nodes.attach(state);
                    else nodes.start();
                    try (var fixture = new Scenarios(nodes, scenarios)) {
                        Exception dependencyFailure = null;
                        for (int i = 0; i < scenarios.size(); i++) {
                            var scenario = scenarios.get(i);
                            RunLogs.heading(scenario.id(), i + 1, scenarios.size());
                            try {
                                if (scenario != Scenario.FIELD && dependencyFailure != null)
                                    throw new IllegalStateException(
                                            "Blocked by party fixture", dependencyFailure);
                                fixture.run(scenario);
                                passed++;
                                System.out.println("✓ " + scenario.id());
                            } catch (Exception error) {
                                if (scenario != Scenario.FIELD && dependencyFailure == null)
                                    dependencyFailure = error;
                                RunLogs.failure(logs, scenario.id(), error);
                            }
                        }
                    }
                }
            } finally {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdown);
                } catch (IllegalStateException ignored) {
                }
            }
        } catch (Exception error) {
            RunLogs.failure(logs, "cluster", error);
            printSummary(passed, scenarios.size());
            System.exit(1);
            return;
        }
        printSummary(passed, scenarios.size());
        if (passed != scenarios.size()) System.exit(1);
    }

    private static void printSummary(int passed, int total) {
        System.out.println("Scenarios: " + passed + "/" + total + " passed");
    }
}
