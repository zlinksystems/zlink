from run_benchmarks import DEFAULT_MSG_SIZES, DEFAULT_STREAM_MSG_SIZES


def test_multi_default_msg_sizes_match_single_policy():
    assert DEFAULT_MSG_SIZES == ("64", "256", "1024", "4096", "16384", "65536")


def test_stream_default_uses_multi_sizes():
    assert DEFAULT_STREAM_MSG_SIZES == ("64", "256", "1024", "4096", "16384", "65536")
