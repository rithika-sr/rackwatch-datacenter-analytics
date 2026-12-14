"""SYNTHETIC operational sources generated around the real Backblaze drive data.

Backblaze publishes drive telemetry only. A data center operations team also lives on work
orders, maintenance schedules, safety logs and an asset registry, so this package simulates
those systems' daily exports. Everything here is synthetic, deterministic for a given seed
and date, and anchored to the real data: a drive that really failed on a day gets a
replacement work order that day, racks are the real storage pods, and so on.
"""
