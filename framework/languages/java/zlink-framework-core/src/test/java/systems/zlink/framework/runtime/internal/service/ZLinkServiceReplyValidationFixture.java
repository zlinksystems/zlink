package systems.zlink.framework.runtime.internal.service;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode;
import zlink.framework.service.v1.ServiceWireV1.RequestTerminalResult;

public final class ZLinkServiceReplyValidationFixture {
    private ZLinkServiceReplyValidationFixture() {}

    public static boolean validTerminalFailure(int terminal, int failure) {
        return validTerminalFailure(ZLinkServiceM6AWireCodec.protobufTerminal(terminal), failure);
    }

    static boolean validTerminalFailure(RequestTerminalResult terminal, int failure) {
        var reply =
                ServiceWireV1.Reply.newBuilder()
                        .setCorrelation(1)
                        .setTerminalResult(terminal)
                        .setTail(
                                ServiceWireV1.RequestSpecificTail.newBuilder()
                                        .setOtherwiseCase(
                                                ServiceWireV1.RequestSpecificTail.OtherwiseCase
                                                        .getDefaultInstance()));
        if (failure != FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) {
            reply.setFailureCodeValue(failure);
        }
        var context =
                new ServiceWireValidator.ValidatorContext(
                        1,
                        -1,
                        false,
                        0,
                        ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE,
                        ServiceWireValidator.NO_CONTEXT);
        return ServiceWireValidator.validate(reply.build(), context) == null;
    }
}
