# SPDX-License-Identifier: MPL-2.0

"""Routed sends trust a RoutingId's validated bytes (#25).

A RoutingId validates its bytes once when it is made, so a routed send passes
those bytes on without converting and checking them again. Other inputs and
RoutingId subclasses keep the generic conversion and length check.
"""

import pytest
import zlink
from zlink._runtime.handles.native_support import _validated_routing_id_bytes


def test_exact_routing_id_passes_its_validated_bytes():
    rid = zlink.RoutingId(b"\x00\x00\x00\x07")
    assert _validated_routing_id_bytes(rid) is rid.to_bytes()


def test_routing_id_subclass_keeps_the_generic_path():
    class Renamed(zlink.RoutingId):
        def to_bytes(self):
            return b"renamed"

    assert _validated_routing_id_bytes(Renamed(b"orig")) == b"renamed"


@pytest.mark.parametrize("value", [b"", bytearray(b""), b"x" * 256])
def test_other_inputs_are_still_checked(value):
    with pytest.raises(ValueError):
        _validated_routing_id_bytes(value)


def test_other_inputs_are_converted():
    assert _validated_routing_id_bytes(bytearray(b"abc")) == b"abc"
    assert _validated_routing_id_bytes(memoryview(b"abc")) == b"abc"
