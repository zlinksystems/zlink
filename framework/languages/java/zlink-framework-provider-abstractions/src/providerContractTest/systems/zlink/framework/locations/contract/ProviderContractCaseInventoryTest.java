package systems.zlink.framework.locations.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;

class ProviderContractCaseInventoryTest {
    private static final Pattern CASE_ID =
            Pattern.compile("\"id\"\\s*:\\s*\"((?:spi|relocation)\\.[^\"]+)\"");

    @Test
    void everyFixtureCaseHasAnExecutableContractMethod() throws Exception {
        var fixture =
                Files.readString(
                        Path.of("../../../runtime/conformance/location-store-provider-v1.json"));
        var expected = new HashSet<String>();
        var matches = CASE_ID.matcher(fixture);
        while (matches.find()) expected.add(matches.group(1));
        var actual = new HashSet<String>();
        addCases(actual, "spi.", LocationProviderContract.class);
        addCases(actual, "relocation.", RelocationProviderContract.class);
        assertEquals(expected, actual);
    }

    private static void addCases(Set<String> cases, String prefix, Class<?> contract) {
        for (Method method : contract.getDeclaredMethods()) {
            if (!method.isAnnotationPresent(Test.class)
                    || method.getName().equals("cancellationBeforeStartDoesNotWrite")) continue;
            cases.add(
                    prefix + method.getName().replaceAll("([a-z])([A-Z])", "$1-$2").toLowerCase());
        }
    }
}
