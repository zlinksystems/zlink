/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.classfile.ClassFile;
import java.lang.classfile.Opcode;
import java.lang.classfile.instruction.InvokeInstruction;
import java.lang.classfile.instruction.NewObjectInstruction;
import java.util.Objects;
import org.junit.jupiter.api.Test;

class CompletionAllocationContractTest {
    @Test
    void submitClosesTheStagedPrefixThroughOneNativeCall() throws Exception {
        try (var bytes = Objects.requireNonNull(
                CompletionOwner.class.getResourceAsStream("CompletionOwner.class"))) {
            var closeCalls = ClassFile.of().parse(bytes.readAllBytes()).methods().stream()
                    .filter(method -> method.methodName().equalsString("submitPartsAttempt"))
                    .flatMap(method -> method.code().stream())
                    .flatMap(code -> code.elementStream())
                    .filter(InvokeInstruction.class::isInstance)
                    .map(InvokeInstruction.class::cast)
                    .filter(call -> call.owner().asInternalName().endsWith("/NativeMessage"))
                    .map(call -> call.name().stringValue())
                    .filter(name -> name.endsWith("Close"))
                    .distinct()
                    .toList();
            assertEquals(java.util.List.of("multipartClose"), closeCalls);
        }
    }

    @Test
    void replyDrainDoesNotAllocateAnIntermediateCompletionRecord() throws Exception {
        assertEquals(0, allocations("CompletionOwner", "$RequestCompletion", null),
            "reply must pass directly to its terminal");
    }

    @Test
    void initialRequestRegistrationAllocatesOnlyTheReplyStage() throws Exception {
        assertEquals(1, allocations("CompletionOwner$Pending", "$Stage", "<init>"),
            "admission stage is required only after backpressure");
    }

    private static long allocations(String owner, String typeSuffix, String methodName)
            throws Exception {
        try (var bytes = Objects.requireNonNull(
                CompletionOwner.class.getResourceAsStream(owner + ".class"))) {
            return ClassFile.of().parse(bytes.readAllBytes()).methods().stream()
                    .filter(method -> methodName == null || method.methodName().equalsString(methodName))
                    .flatMap(method -> method.code().stream())
                    .flatMap(code -> code.elementStream())
                    .filter(NewObjectInstruction.class::isInstance)
                    .map(NewObjectInstruction.class::cast)
                    .filter(instruction -> instruction.opcode() == Opcode.NEW)
                    .filter(instruction -> instruction.className().asInternalName()
                            .endsWith(typeSuffix))
                    .count();
        }
    }
}
