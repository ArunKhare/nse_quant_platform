"""Print a read-only snapshot of optional Redis process health."""

from __future__ import annotations

import argparse
import json
import os

from nse_quant.ops.redis_health import inspect_redis_process_health


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--expected-role",
        action="append",
        default=[],
        help="Expected process role; repeat to declare multiple roles.",
    )
    parser.add_argument("--max-age-seconds", type=float, default=45.0)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    url = os.environ.get("REDIS_URL", "").strip()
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
        socket_connect_timeout=1.0,
        socket_timeout=1.0,
    )
    try:
        client.ping()
        report = inspect_redis_process_health(
            client,
            expected_roles=tuple(args.expected_role),
            max_age_seconds=args.max_age_seconds,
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
