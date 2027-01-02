package MyGame.e2e;

import MyGame.*;

import java.nio.file.Path;
import java.util.*;

public final class Program {
    private Program() {}

    public static void main(String[] args) throws Exception {
        boolean attach = false;
        boolean multi = false;
        boolean checkStructure = false;
        String scenarioArg = null;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--attach" -> attach = true;
                case "--multi" -> multi = true;
                case "--check-structure" -> checkStructure = true;
                case "--scenario" -> {
                    Structure.require(i + 1 < args.length, "Use --scenario a,b");
                    scenarioArg = args[++i];
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }
        var root = Path.of("").toAbsolutePath().normalize();
        Structure.check(root);
        if (checkStructure) return;
        var requested =
                (scenarioArg == null ? Names.SCENARIOS : List.of(scenarioArg.split(",", -1)))
                        .stream().map(Scenario::parse).toList();
        Structure.require(
                !requested.isEmpty() && new HashSet<>(requested).size() == requested.size(),
                "Invalid scenarios");
        var selected = Arrays.stream(Scenario.values()).filter(requested::contains).toList();
        var state = attach ? ServerHost.connection(root) : null;
        Structure.require(
                !attach || state != null, "The running server stopped before e2e could attach.");
        var scenarios = new ArrayList<>(selected);
        if (attach || !multi) {
            for (var scenario : selected) {
                String reason =
                        switch (scenario) {
                            case UPDATE ->
                                    attach
                                            ? "requires draining and replacing a play node"
                                                    + " (isolated --multi required)"
                                            : "requires draining and replacing a play node (run"
                                                    + " with --multi)";
                            default -> null;
                        };
                if (reason != null) {
                    scenarios.remove(scenario);
                    System.out.printf("Skipping %s: %s.%n", scenario.id(), reason);
                }
            }
        }
        var logs = RunLogs.create(root);
        int passed = 0;
        for (int i = 0; i < scenarios.size(); i++) {
            var scenario = scenarios.get(i);
            RunLogs.heading(scenario.id(), i + 1, scenarios.size());
            var scenarioLogs = attach ? logs : logs.resolve(scenario.id());
            try {
                var nodes = new Nodes(root, scenarioLogs);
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
                    if (attach) nodes.attach(state);
                    else if (multi) nodes.startMulti();
                    else nodes.start();
                    Scenarios.run(scenario, nodes);
                } finally {
                    try {
                        Runtime.getRuntime().removeShutdownHook(shutdown);
                    } catch (IllegalStateException ignored) {
                    }
                }
            } catch (Exception error) {
                RunLogs.failure(logs, scenario.id(), error);
                continue;
            }
            passed++;
            System.out.println("✓ " + scenario.id());
        }
        printSummary(passed, scenarios.size());
        if (passed != scenarios.size()) System.exit(1);
    }

    private static void printSummary(int passed, int total) {
        System.out.println("Scenarios: " + passed + "/" + total + " passed");
    }
}
