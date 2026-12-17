/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.classfile.ClassFile;
import java.lang.classfile.instruction.NewObjectInstruction;
import java.util.Objects;
import org.junit.jupiter.api.Test;

class CompletionAllocationContractTest {
    @Test
    void replyDrainDoesNotAllocateAnIntermediateCompletionRecord() throws Exception {
        try (var bytes = Objects.requireNonNull(
                CompletionOwner.class.getResourceAsStream("CompletionOwner.class"))) {
            long records = ClassFile.of().parse(bytes.readAllBytes()).methods().stream()
                    .flatMap(method -> method.code().stream())
                    .flatMap(code -> code.elementStream())
                    .filter(NewObjectInstruction.class::isInstance)
                    .map(NewObjectInstruction.class::cast)
                    .filter(instruction -> instruction.className().asInternalName()
                            .endsWith("$RequestCompletion"))
                    .count();
            assertEquals(0, records, "reply must pass directly to its terminal");
        }
    }
}
