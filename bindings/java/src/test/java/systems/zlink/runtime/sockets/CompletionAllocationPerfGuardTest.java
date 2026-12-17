/* SPDX-License-Identifier: MPL-2.0 */
// #25 할당 회귀 guard. 스펙 계약 아님.
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.classfile.ClassFile;
import java.lang.classfile.instruction.InvokeInstruction;
import java.lang.classfile.instruction.NewObjectInstruction;
import java.util.List;
import java.util.Objects;
import org.junit.jupiter.api.Test;

class CompletionAllocationPerfGuardTest {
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
            assertEquals(List.of("multipartClose"), closeCalls);
        }
    }

    @Test
    void initialRequestRegistrationAllocatesOnlyTheReplyStage() throws Exception {
        assertEquals(1, initialStageAllocations(),
            "admission stage is required only after backpressure");
    }

    private static long initialStageAllocations() throws Exception {
        try (var bytes = Objects.requireNonNull(
                CompletionOwner.class.getResourceAsStream("CompletionOwner$Pending.class"))) {
            return ClassFile.of().parse(bytes.readAllBytes()).methods().stream()
                    .filter(method -> method.methodName().equalsString("<init>"))
                    .flatMap(method -> method.code().stream())
                    .flatMap(code -> code.elementStream())
                    .filter(NewObjectInstruction.class::isInstance)
                    .map(NewObjectInstruction.class::cast)
                    .filter(instruction -> instruction.className().asInternalName()
                            .equals(CompletionOwner.class.getName().replace('.', '/') + "$Stage"))
                    .count();
        }
    }
}
