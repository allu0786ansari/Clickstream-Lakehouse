"""
tests/unit/test_geo.py
──────────────────────
Patch test suite for the IP -> region mapping used by Silver enrichment.
"""
from __future__ import annotations

from spark_jobs.geo import ip_to_region, REGIONS


def test_same_ip_always_maps_to_same_region():
    assert ip_to_region("142.250.80.14") == ip_to_region("142.250.80.14")


def test_none_maps_to_unknown():
    assert ip_to_region(None) == "unknown"


def test_malformed_ip_maps_to_unknown():
    assert ip_to_region("not-an-ip") == "unknown"


def test_result_is_always_a_known_region():
    for ip in ["1.2.3.4", "255.0.0.1", "8.8.8.8", "192.168.1.1"]:
        assert ip_to_region(ip) in REGIONS