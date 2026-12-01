"""Tests for the pure parts of scripts/experiment.py (no Docker needed)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import experiment as ex  # noqa: E402


def signed(x):
    return x - (1 << 32) if x >= 1 << 31 else x


def test_murmur2_matches_kafka_reference_values():
    # values from Apache Kafka's UtilsTest.testMurmur2
    cases = {"21": -973932308, "foobar": -790332482, "a-little-bit-long-string": -985981536,
             "a-little-bit-longer-string": -1486304829,
             "lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8": -58897971, "abc": 479470107}
    for text, expected in cases.items():
        assert signed(ex.murmur2(text.encode())) == expected, text


def test_partition_in_range():
    assert all(0 <= ex.partition_for(f"key-{i}") < 6 for i in range(200))


def rows(series, start=0):
    out = []
    for i, overrides in enumerate(series):
        r = {"t_s": start + 2 * i, "db_live_nodes": 3, "db_ranges_unavailable": 0,
             "db_ranges_underreplicated": 0, "brokers_up": 3, "broker_underreplicated": 0,
             "processors_up": 2, "apis_up": 2, "queue_lag": 10, "inserted_per_s": 30,
             "acked_per_s": 30, "api_errors_per_s": 0, "batch_p95_s": 0.1}
        r.update(overrides)
        out.append(r)
    return out


def test_f1_detection_and_recovery():
    healthy = [{}] * 60                                     # 0..118 s
    down = [{"db_live_nodes": 2, "db_ranges_underreplicated": 30}] * 10   # 120..138 s
    catching_up = [{"db_ranges_underreplicated": 5}] * 5   # after restart at 140 s
    back = [{}] * 10
    r = rows(healthy + [{}] + down + catching_up + back)
    t = ex.analyse(r, "F1", t_start=119, t_end=140)
    assert t["detection_s"] == 3                            # first alarm at 122 s
    assert t["recovery_after_fault_end_s"] is not None and 8 <= t["recovery_after_fault_end_s"] <= 16


def test_f3_needs_both_processors_back():
    r = rows([{}] * 40 + [{"processors_up": 1, "queue_lag": 900}] * 10 + [{}] * 10)
    t = ex.analyse(r, "F3", t_start=80, t_end=100)
    assert t["detection_s"] == 0 and t["max_queue_lag_during"] == 900


def test_no_alarm_means_no_detection():
    r = rows([{}] * 60)
    assert ex.analyse(r, "F2", t_start=60, t_end=80)["detection_s"] is None


def test_single_sample_blip_is_ignored():
    r = rows([{}] * 40 + [{"db_live_nodes": 0}] + [{}] * 20)   # one bad scrape after the fault
    t = ex.analyse(r, "F1", t_start=78, t_end=100)
    assert t["detection_s"] is None


def test_blips_before_fault_are_counted():
    r = rows([{}] * 35 + [{"db_live_nodes": 0}] * 2 + [{}] * 30)
    t = ex.analyse(r, "F1", t_start=110, t_end=130)
    assert t["alarm_pairs_before_fault"] == 1
