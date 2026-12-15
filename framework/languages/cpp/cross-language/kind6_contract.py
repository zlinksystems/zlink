"""Shared application data for the kind 6 round trip."""

CHANNELS = (0, 200, 255)
BURST = 100
RELIABLE = 6


def packet(stream, seq, channel=None):
    return {"stream": stream, "seq": seq, "channel": channel,
            "value": f"{stream}/{channel if channel is not None else '-'}/{seq}"}
