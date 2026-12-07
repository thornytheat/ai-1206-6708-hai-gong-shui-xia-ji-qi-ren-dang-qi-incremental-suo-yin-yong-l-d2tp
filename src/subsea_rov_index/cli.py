"""Structured CLI subcommands for subsea ROV indexing and swell-cancellation rollback."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile
from typing import Any, Sequence

from subsea_rov_index.core import SubseaRovError
from subsea_rov_index.server import SubseaRovEngine


def _sample_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


def _load_json(path: str | Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data


def run_demo_scenario(db_path: str | Path | None = None) -> dict[str, Any]:
    """Execute end-to-end normal ROV schedule ingest, switch, seek, swell abort & rollback."""
    samples = _sample_dir()
    schedule = _load_json(samples / "rov_dive_schedule.json")
    swell_events = _load_json(samples / "swell_abort_events.json")

    with tempfile.TemporaryDirectory() as tmp_dir:
        resolved_db = Path(db_path) if db_path is not None else Path(tmp_dir) / "demo.sqlite3"
        export_file = Path(tmp_dir) / "dispatch_export.json"
        engine = SubseaRovEngine(db_path=resolved_db)
        try:
            stage_v1 = engine.ingest_delta_payload(
                {
                    "epoch_seq": 1,
                    "parent_epoch": 0,
                    "label": schedule["epoch_label"],
                    "alias_groups": schedule["alias_groups"],
                    "deltas": schedule["deltas"],
                    "auto_switch": True,
                }
            )
            seek_v1 = engine.seek_and_rank_payload(schedule["default_query"])
            cancel_res = engine.cancel_swell_payload({"events": swell_events["swell_events"]})

            # Stage epoch 2 snapshot inheriting valid slots only, then switch and rollback to epoch 1
            engine.ingest_delta_payload(
                {
                    "epoch_seq": 2,
                    "parent_epoch": 1,
                    "label": "post-swell-rebalance",
                    "deltas": [schedule["deltas"][2]],
                    "auto_switch": True,
                }
            )
            cur_ver = engine.store.active_state().active_version
            rollback_res = engine.rollback_snapshot_payload(
                {
                    "target_epoch": 1,
                    "expected_version": cur_ver,
                    "reason": "SWELL_HS_EXCEEDED_ROLLBACK",
                }
            )
            seek_after_rollback = engine.seek_and_rank_payload(schedule["default_query"])
            archive_res = engine.query_dispatch_archive(export_json=True, export_path=export_file)
            return {
                "scenario": "demo",
                "stage_and_switch_epoch_1": stage_v1,
                "seek_before_swell": seek_v1,
                "swell_cancellation": cancel_res,
                "rollback_to_epoch_1": rollback_res,
                "seek_after_rollback": seek_after_rollback,
                "dispatch_archive_summary": {
                    "active_epoch": archive_res["active_epoch"],
                    "active_version": archive_res["active_version"],
                    "active_voucher_count": len(archive_res["active_vouchers"]),
                    "historical_voucher_count": len(archive_res["historical_vouchers"]),
                    "export_receipt": archive_res.get("export_receipt"),
                },
            }
        finally:
            engine.close()


def run_degraded_scenario(db_path: str | Path | None = None) -> dict[str, Any]:
    """Execute degraded telemetry, duplicate/stale deltas, tombstones, and empty-pool checks."""
    samples = _sample_dir()
    degraded = _load_json(samples / "degraded_telemetry_cases.json")
    swell_events = _load_json(samples / "swell_abort_events.json")

    with tempfile.TemporaryDirectory() as tmp_dir:
        resolved_db = Path(db_path) if db_path is not None else Path(tmp_dir) / "degraded.sqlite3"
        engine = SubseaRovEngine(db_path=resolved_db)
        try:
            ingest_shuffled = engine.ingest_delta_payload(
                {
                    "epoch_seq": 1,
                    "parent_epoch": 0,
                    "label": "degraded-telemetry-epoch",
                    "deltas": degraded["shuffled_alias_deltas"],
                    "auto_switch": True,
                }
            )
            ingest_dup_stale = engine.ingest_delta_payload(
                {
                    "epoch_seq": 1,
                    "deltas": degraded["duplicate_and_stale_deltas"],
                }
            )

            # Batch=1 vs padded batch invariance on constant & 1e6-offset features
            seek_out = engine.seek_svc.seek(
                {
                    "min_depth_m": 2500,
                    "deck_bays": ["A-STERN-LARS"],
                    "start_utc": "2026-06-09T00:00:00Z",
                    "end_utc": "2026-06-09T06:00:00Z",
                    "target_telemetry": [100000.1, 100000.2, 50.0, 50.0],
                    "top_k": 5,
                }
            )
            single_rank = engine.rank.rank_seek_result(seek_out, extra_padding=0)
            padded_rank = engine.rank.rank_seek_result(seek_out, extra_padding=4)
            batch_diff = abs(
                single_rank.items[0].readiness_score - padded_rank.items[0].readiness_score
            )

            # Invalid interval error capture
            try:
                engine.ingest_delta_payload({"epoch_seq": 1, "deltas": [degraded["invalid_interval_delta"]]})
                interval_error = None
            except SubseaRovError as exc:
                interval_error = exc.to_dict()

            # Swell tombstone + resurrection block
            engine.cancel_swell_payload({"events": swell_events["swell_events"]})
            resurrect_res = engine.ingest_delta_payload(
                {"epoch_seq": 1, "deltas": [swell_events["resurrection_replay_attempt"]]}
            )

            # Empty pool safe semantics
            empty_pool = engine.seek_and_rank_payload(degraded["empty_pool_query"])

            # Stale optimistic version rejection
            try:
                engine.switch_snapshot_payload({"epoch_seq": 1, "expected_version": 1})
                stale_version_error = None
            except SubseaRovError as exc:
                stale_version_error = exc.to_dict()

            return {
                "scenario": "degraded",
                "shuffled_ingest": ingest_shuffled["ingest"],
                "duplicate_and_stale_ingest": ingest_dup_stale["ingest"],
                "batch_invariance_max_diff": batch_diff,
                "invalid_interval_error": interval_error,
                "resurrection_blocked_ingest": resurrect_res["ingest"],
                "empty_pool_seek": empty_pool["seek"],
                "stale_version_error": stale_version_error,
            }
        finally:
            engine.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="subsea-rov-index",
        description="Offshore subsea ROV dive-window incremental index & swell rollback CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run normal schedule, seek, swell abort & rollback demo")
    p_demo.add_argument("--db", default=None, help="Optional SQLite DB path")

    p_deg = sub.add_parser("degraded", help="Run degraded telemetry & safety invariant demo")
    p_deg.add_argument("--db", default=None, help="Optional SQLite DB path")

    p_ing = sub.add_parser("ingest", help="Ingest dive deltas from JSON file")
    p_ing.add_argument("--db", required=True, help="SQLite DB path")
    p_ing.add_argument("--input", required=True, help="Input JSON payload file")
    p_ing.add_argument("--epoch", type=int, default=None, help="Override target epoch")

    p_can = sub.add_parser("cancel", help="Submit swell cancellation events from JSON file")
    p_can.add_argument("--db", required=True, help="SQLite DB path")
    p_can.add_argument("--input", required=True, help="Input JSON payload file")

    p_sw = sub.add_parser("switch", help="Switch active ROV snapshot epoch")
    p_sw.add_argument("--db", required=True, help="SQLite DB path")
    p_sw.add_argument("--epoch", type=int, required=True, help="Target epoch")
    p_sw.add_argument("--expected-version", type=int, required=True, help="Optimistic lock version")

    p_rb = sub.add_parser("rollback", help="Rollback active ROV snapshot epoch")
    p_rb.add_argument("--db", required=True, help="SQLite DB path")
    p_rb.add_argument("--target-epoch", type=int, required=True, help="Safe target epoch")
    p_rb.add_argument("--expected-version", type=int, required=True, help="Optimistic lock version")
    p_rb.add_argument("--reason", default="SWELL_ROLLBACK", help="Rollback reason")

    p_seek = sub.add_parser("seek", help="Seek eligible ROV dive windows")
    p_seek.add_argument("--db", required=True, help="SQLite DB path")
    p_seek.add_argument("--min-depth", type=int, required=True, help="Minimum required depth (m)")
    p_seek.add_argument("--deck-bay", action="append", default=[], help="Allowed deck crane bay")
    p_seek.add_argument("--start-utc", required=True, help="Window start ISO-8601 UTC")
    p_seek.add_argument("--end-utc", required=True, help="Window end ISO-8601 UTC")
    p_seek.add_argument("--telemetry", default="420,980,215,0.95", help="4 comma-separated floats")
    p_seek.add_argument("--top-k", type=int, default=5, help="Maximum candidates")

    p_sign = sub.add_parser("order-sign", help="Idempotently sign a multi-dive dispatch order from JSON file")
    p_sign.add_argument("--db", required=True, help="SQLite DB path")
    p_sign.add_argument("--input", required=True, help="Input sign-request JSON payload file")

    p_orders = sub.add_parser("orders", help="Query signed dispatch orders and post-cancel dispositions")
    p_orders.add_argument("--db", required=True, help="SQLite DB path")
    p_orders.add_argument("--order-id", default=None, help="Filter by order id")
    p_orders.add_argument("--slot", default=None, help="Filter by slot id")
    p_orders.add_argument("--hull", default=None, help="Filter by hull name/alias")
    p_orders.add_argument("--status", default=None, help="Filter adjudication status")

    p_continue = sub.add_parser("order-continue", help="Issue continuation order for retainable lines")
    p_continue.add_argument("--db", required=True, help="SQLite DB path")
    p_continue.add_argument("--order-id", required=True, help="Original signed order id")
    p_continue.add_argument("--idempotency-key", default=None, help="Optional retry idempotency key")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "demo":
            result = run_demo_scenario(args.db)
        elif args.command == "degraded":
            result = run_degraded_scenario(args.db)
        else:
            engine = SubseaRovEngine(db_path=args.db)
            try:
                if args.command == "ingest":
                    payload = _load_json(args.input)
                    if args.epoch is not None:
                        payload["epoch_seq"] = args.epoch
                    result = engine.ingest_delta_payload(payload)
                elif args.command == "cancel":
                    payload = _load_json(args.input)
                    result = engine.cancel_swell_payload(payload)
                elif args.command == "switch":
                    result = engine.switch_snapshot_payload(
                        {"epoch_seq": args.epoch, "expected_version": args.expected_version}
                    )
                elif args.command == "rollback":
                    result = engine.rollback_snapshot_payload(
                        {
                            "target_epoch": args.target_epoch,
                            "expected_version": args.expected_version,
                            "reason": args.reason,
                        }
                    )
                elif args.command == "seek":
                    vec = [float(x) for x in args.telemetry.split(",")]
                    result = engine.seek_and_rank_payload(
                        {
                            "min_depth_m": args.min_depth,
                            "deck_bays": args.deck_bay,
                            "start_utc": args.start_utc,
                            "end_utc": args.end_utc,
                            "target_telemetry": vec,
                            "top_k": args.top_k,
                        }
                    )
                elif args.command == "order-sign":
                    payload = _load_json(args.input)
                    result = engine.sign_dispatch_order_payload(payload)
                elif args.command == "orders":
                    result = engine.query_order_ledger_payload(
                        {
                            "order_id": args.order_id or "",
                            "slot_id": args.slot or "",
                            "hull_name": args.hull or "",
                            "status": args.status or "",
                        }
                    )
                elif args.command == "order-continue":
                    result = engine.continue_dispatch_order_payload(
                        args.order_id,
                        {"idempotency_key": args.idempotency_key} if args.idempotency_key else {},
                    )
                else:
                    parser.error(f"Unknown command {args.command}")
                    return 2
            finally:
                engine.close()

        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    except SubseaRovError as exc:
        print(json.dumps(exc.to_dict(), indent=2, ensure_ascii=False))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
