# Architecture

Lantern separates planning, execution, validation, and review into explicit workflow stages.

A single semantic writer owns one revision while deterministic renderers produce presentation and document artifacts.

Every factual claim links to evidence records, and every final artifact is recorded with a SHA-256 digest.

Provider capacity is bounded so a large model cannot starve low-latency operator tasks.
