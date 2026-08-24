"""
spark_jobs/geo.py
────────────────────
Deterministic, fully-offline IP -> region mapping. A real GeoIP database
(MaxMind GeoLite2, etc.) requires an account signup even on its "free"
tier — that breaks this project's zero-external-signup constraint, and
since every IP here is itself Faker-generated rather than a real client
IP, a real lookup would just attach real-world answers to fake data.
This bucket-by-first-octet approach demonstrates the same engineering
pattern (parse IP, enrich with a derived region) honestly, without
pretending the result is real geography. Swapping in a real MaxMind DB
later is a one-function change — call sites don't need to know.
"""
from __future__ import annotations

REGIONS = ["US-West", "US-East", "EU-West", "EU-East", "APAC", "SA", "unknown"]


def ip_to_region(ip: str | None) -> str:
    if not ip:
        return "unknown"
    try:
        first_octet = int(ip.split(".")[0])
    except (ValueError, IndexError):
        return "unknown"
    return REGIONS[first_octet % (len(REGIONS) - 1)]