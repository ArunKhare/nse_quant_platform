"""Print a read-only snapshot of optional Redis process health."""

from __future__ import annotations

import argparse
import json
from nse_quant.core.settings import load_settings
from nse_quant.ops.redis_health import inspect_redis_process_health


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--expected-role",
        action="append",
        default=[],
        help="Expected process role; repeat to declare multiple roles.",
    )
    parser.add_argument("--max-age-seconds", type=float, default=None)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    settings = load_settings()
    redis_settings = settings.redis
    url = (settings.redis_url or "").strip()
    if not redis_settings.enabled:
        print(json.dumps({"health": "DISABLED", "reason": "redis.enabled_is_false"}))
        return 0
    if not url:
        print(json.dumps({"health": "DISABLED", "reason": "REDIS_URL_not_configured"}))
        return 0
    try:
        import redis
    except ImportError:
        print(json.dumps({"health": "REDIS_UNAVAILABLE", "error": "redis_extra_not_installed"}))
        return 2
    client = redis.Redis.from_url(
        url,
        decode_responses=True,
        socket_connect_timeout=redis_settings.connect_timeout_seconds,
        socket_timeout=redis_settings.socket_timeout_seconds,
        health_check_interval=redis_settings.health_check_interval_seconds,
    )
    try:
        client.ping()
        report = inspect_redis_process_health(
            client,
            expected_roles=tuple(args.expected_role),
            max_age_seconds=(
                args.max_age_seconds
                if args.max_age_seconds is not None
                else redis_settings.health_max_age_seconds
            ),
            scan_count=redis_settings.health_scan_count,
            max_records=redis_settings.health_max_records,
        )
        print(report.to_json())
        return 0 if report.health == "HEALTHY" else 2
    except Exception as exc:
        print(json.dumps({"health": "REDIS_UNAVAILABLE", "error": type(exc).__name__}))
        return 2
    finally:
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())
