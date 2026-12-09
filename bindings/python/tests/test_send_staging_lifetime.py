# SPDX-License-Identifier: MPL-2.0

import asyncio

import pytest
import zlink

from zlink._runtime.messaging import routed_async


@pytest.mark.skipif(routed_async._native_extension is None, reason="native staging")
def test_close_before_send_registration_releases_staging(monkeypatch):
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.Message.from_(b"caller-owned" * 64) as source,
        ):
            owner = dealer._completion_owner
            initial_refs = source.ref_count()
            attempt_send = owner._attempt_send

            def close_then_attempt(entry):
                dealer.close()
                return attempt_send(entry)

            monkeypatch.setattr(owner, "_attempt_send", close_then_attempt)
            with pytest.raises(zlink.SubmitError):
                dealer.send().message(source).submit()

            assert source.to_bytes() == b"caller-owned" * 64
            assert source.ref_count() == initial_refs

    asyncio.run(exercise())
