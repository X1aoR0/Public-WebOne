"""CLI entrypoint for cleaner-service."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from pydantic import ValidationError

from cleaner_service import __version__
from cleaner_service.config import CleanerServiceConfig
from cleaner_service.llm_client import LLMReviewClient
from cleaner_service.health import start_health_server
from cleaner_service.minio_writer import MinIOJsonWriter
from cleaner_service.models import CrawlResultRef
from cleaner_service.paths import dataset_paths
from cleaner_service.prepare import prepare_llm_input
from cleaner_service.review import StubReviewClient
from cleaner_service.worker import CleanerServiceWorker


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="webone-cleaner-service",
        description="Consume crawl results and let LLM extract training text while reviewing quality.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="command")

    process = subparsers.add_parser("process-one-json", help="Process one crawl_result JSON with a local body file.")
    process.add_argument("--crawl-result-json", required=True)
    process.add_argument("--body-file", required=True)
    process.add_argument("--reviewer", choices=["stub", "llm"], default="stub")
    process.add_argument("--write-minio", action="store_true")

    loop = subparsers.add_parser("worker-loop", help="Run the cleaner-service worker loop skeleton.")
    loop.add_argument("--reviewer", choices=["stub", "llm"], default="llm")
    loop.add_argument("--max-iterations", type=int)
    loop.add_argument("--idle-sleep-seconds", type=float, default=1.0)
    loop.add_argument("--timeout-seconds", type=float, default=1.0)

    subparsers.add_parser("health", help="Validate configuration and print service health.")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "process-one-json":
        return _process_one_json(args)
    if args.command == "worker-loop":
        return _worker_loop(args)
    if args.command == "health":
        return _health()
    parser.print_help()
    return 0


def _process_one_json(args: argparse.Namespace) -> int:
    try:
        payload = json.loads(Path(args.crawl_result_json).read_text())
        result = CrawlResultRef.from_payload(payload)
        body = Path(args.body_file).read_bytes()
    except (OSError, json.JSONDecodeError, ValidationError, ValueError) as exc:
        print(f"error={exc}", file=sys.stderr)
        return 1

    try:
        prepared_input = prepare_llm_input(result, body)
        config = CleanerServiceConfig.from_env()
        reviewer = _reviewer(args.reviewer, config)
        review = reviewer.review(prepared_input)
        paths = dataset_paths(config.output_root_prefix, result)
        output = {
            "url": result.url,
            "paths": paths.model_dump(),
            "llm_review": review.model_dump(mode="json"),
        }
        if args.write_minio:
            output["written_uri"] = MinIOJsonWriter(config).write_llm_review(paths.llm_review, review)
    except Exception as exc:
        print(f"error={exc}", file=sys.stderr)
        return 1
    print(json.dumps(output, ensure_ascii=False, sort_keys=True))
    return 0


def _reviewer(name: str, config: CleanerServiceConfig):
    if name == "stub":
        return StubReviewClient()
    if not config.llm_api_key:
        raise ValueError("WEBONE_LLM_API_KEY must be set when --reviewer llm")
    return LLMReviewClient(
        api_key=config.llm_api_key,
        base_url=config.llm_base_url,
        model=config.llm_model,
    )


def _worker_loop(args: argparse.Namespace) -> int:
    config = CleanerServiceConfig.from_env()
    health_server, _, health_state = start_health_server(config)
    try:
        worker = CleanerServiceWorker(config, reviewer=StubReviewClient() if args.reviewer == "stub" else None)
    except Exception as exc:
        health_server.shutdown()
        health_server.server_close()
        print(f"error={exc}", file=sys.stderr)
        return 1
    try:
        iteration = 0
        while args.max_iterations is None or iteration < args.max_iterations:
            iteration += 1
            result = worker.process_once(timeout_seconds=args.timeout_seconds)
            payload = result.to_dict()
            payload["iteration"] = iteration
            health_state.update(payload)
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)
            if payload["status"] == "failed":
                return 1
            if payload["status"] == "no_message" and args.idle_sleep_seconds > 0:
                time.sleep(args.idle_sleep_seconds)
        return 0
    finally:
        worker.close()
        health_server.shutdown()
        health_server.server_close()


def _health() -> int:
    config = CleanerServiceConfig.from_env()
    print(json.dumps({
        "status": "ok",
        "env": config.env,
        "topic": config.crawl_results_topic,
        "bucket": config.minio_bucket,
        "llm_model": config.llm_model,
        "llm_configured": bool(config.llm_api_key),
        "health_bind_host": config.health_bind_host,
        "health_port": config.health_port,
    }, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
