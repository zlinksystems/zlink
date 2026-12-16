import errno
from unittest.mock import Mock

import pytest
import zlink

from perf_multi_reqrep_server import submit_reqrep_reply


def test_reply_waits_for_writable_on_eagain_only():
    request = Mock()
    submit = request.reply.return_value.messages.return_value.submit
    submit.side_effect = [
        zlink.SubmitError(zlink.SubmitResult.BACKPRESSURED, errno.EAGAIN),
        None,
        zlink.SubmitError(zlink.SubmitResult.BACKPRESSURED, errno.ETIMEDOUT),
    ]
    parts = (b"request", b"")
    assert submit_reqrep_reply(request, parts) is None
    assert submit.call_count == 1
    assert submit_reqrep_reply(request, parts)
    with pytest.raises(zlink.SubmitError):
        submit_reqrep_reply(request, parts)
