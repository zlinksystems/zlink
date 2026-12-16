package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator.CommandTransfer;

import zlink.framework.service.v1.ServiceWireV1.InstanceOperationKind;
import zlink.framework.service.v1.ServiceWireV1.InstanceSpot;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.util.stream.Stream;

final class ZLinkJavaRawMeshNodeIngressTransferTest {
    @ParameterizedTest(name = "{0}: {2}")
    @MethodSource("commandTransfers")
    void classifiesEveryGeneratedCommand(
            String fieldName, ServiceRecord record, CommandTransfer expected) {
        assertEquals(expected, ZLinkJavaRawMeshNode.ingressTransfer(record), fieldName);
    }

    @Test
    void unsetCommandHasNoTransfer() {
        assertNull(ZLinkJavaRawMeshNode.ingressTransfer(ServiceRecord.getDefaultInstance()));
    }

    private static Stream<Arguments> commandTransfers() {
        return ServiceWireValidator.COMMANDS.stream()
                .flatMap(
                        command -> {
                            if (command.transfer() == CommandTransfer.OPERATION_KIND) {
                                return Stream.of(
                                        instanceSpotTransfer(
                                                command.field(),
                                                InstanceOperationKind.INSTANCE_OPERATION_KIND_SEND,
                                                CommandTransfer.SEND),
                                        instanceSpotTransfer(
                                                command.field(),
                                                InstanceOperationKind
                                                        .INSTANCE_OPERATION_KIND_REQUEST,
                                                CommandTransfer.REQUEST));
                            }
                            var field =
                                    ServiceRecord.getDescriptor().findFieldByNumber(command.id());
                            var record = ServiceRecord.newBuilder();
                            record.setField(field, record.newBuilderForField(field).buildPartial());
                            return Stream.of(
                                    Arguments.of(
                                            command.field(), record.build(), command.transfer()));
                        });
    }

    private static Arguments instanceSpotTransfer(
            String fieldName, InstanceOperationKind kind, CommandTransfer expected) {
        var record =
                ServiceRecord.newBuilder()
                        .setInstanceSpot(InstanceSpot.newBuilder().setOperationKind(kind))
                        .build();
        return Arguments.of(fieldName, record, expected);
    }
}
