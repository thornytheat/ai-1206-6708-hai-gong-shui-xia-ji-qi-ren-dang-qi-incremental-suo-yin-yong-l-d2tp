"""Standard-library ThreadingHTTPServer and engine orchestrator for subsea_rov_index."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from subsea_rov_index.core import InvalidPayloadError, RovWalStore, SubseaRovError
from subsea_rov_index.depth_cell_seg import DepthCellSegService
from subsea_rov_index.dive_delta_ingest import DiveDeltaIngestService
from subsea_rov_index.dive_ready_rank import DiveReadyRankService
from subsea_rov_index.rov_dispatch_log import RovDispatchLogService
from subsea_rov_index.rov_snap_registry import RovSnapRegistryService
from subsea_rov_index.rov_snap_registry.contracts import parse_switch_request
from subsea_rov_index.rov_window_seek import RovWindowSeekService
from subsea_rov_index.swell_cancel_rev import SwellCancelRevService

ROUTE_CATALOG = [
    {"method": "GET", "path": "/healthz", "description": "Service health & active ROV snapshot epoch"},
    {"method": "GET", "path": "/routes", "description": "List all available HTTP routes"},
    {"method": "POST", "path": "/api/rov/delta", "description": "Ingest ROV dive-window deltas & stage epoch"},
    {"method": "POST", "path": "/api/rov/cancel", "description": "Record swell-threshold cancellation tombstones"},
    {"method": "POST", "path": "/api/rov/snap/switch", "description": "Optimistically switch active ROV epoch"},
    {"method": "POST", "path": "/api/rov/snap/rollback", "description": "Optimistically rollback to safe ROV epoch"},
    {"method": "POST", "path": "/api/rov/seek", "description": "Multi-path RRF+IPS seek & batch-invariant ranking"},
    {"method": "GET", "path": "/api/rov/dispatch", "description": "Query & optionally export dispatch vouchers"},
]


class SubseaRovEngine:
    """Unified multi-module coordinator backed by SQLite WAL storage."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        policy_cfg: dict[str, Any] | None = None,
        swell_cfg: dict[str, Any] | None = None,
        allow_readonly_fallback: bool = True,
    ) -> None:
        self.store = RovWalStore(
            db_path=db_path,
            policy_cfg=policy_cfg,
            swell_cfg=swell_cfg,
            allow_readonly_fallback=allow_readonly_fallback,
        )
        self.ingest = DiveDeltaIngestService(store=self.store)
        self.segment = DepthCellSegService(store=self.store)
        self.swell = SwellCancelRevService(store=self.store, ingest_service=self.ingest)
        self.seek_svc = RovWindowSeekService(
            store=self.store,
            segment_service=self.segment,
            swell_service=self.swell,
        )
        self.rank = DiveReadyRankService(store=self.store)
        self.dispatch = RovDispatchLogService(store=self.store)
        self.registry = RovSnapRegistryService(
            store=self.store,
            ingest_service=self.ingest,
            segment_service=self.segment,
            swell_service=self.swell,
            seek_service=self.seek_svc,
            rank_service=self.rank,
            dispatch_service=self.dispatch,
        )

    def close(self) -> None:
        self.store.close()

    def health(self) -> dict[str, Any]:
        state = self.store.active_state()
        return {
            "status": "ok",
            "service": "subsea_rov_index",
            "active_epoch": state.active_epoch,
            "active_version": state.active_version,
            "config_hash": state.config_hash,
            "readonly_fallback": state.readonly_fallback,
            "fallback_reason": state.fallback_reason,
        }

    def ingest_delta_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        if "deltas" in payload:
            raw_deltas = payload["deltas"]
        elif "hull_name" in payload:
            raw_deltas = [payload]
        else:
            raise InvalidPayloadError("Delta payload must contain 'deltas' list or a delta object.")
        if not isinstance(raw_deltas, list):
            raise InvalidPayloadError("'deltas' must be a list of dive delta records.")

        alias_groups = payload.get("alias_groups")
        if alias_groups is not None and not isinstance(alias_groups, list):
            raise InvalidPayloadError("'alias_groups' must be a list of alias lists.")

        state = self.store.active_state()
        target_epoch = int(payload.get("epoch_seq", state.active_epoch))
        parent_epoch = payload.get("parent_epoch")
        if parent_epoch is not None:
            parent_epoch = int(parent_epoch)
        label = str(payload.get("label", f"epoch-{target_epoch}")).strip() or f"epoch-{target_epoch}"

        ingest_report = self.ingest.ingest_deltas(
            raw_deltas=raw_deltas,
            alias_groups=alias_groups,
            target_epoch=target_epoch,
        )
        stage_summary = self.registry.stage_epoch_snapshot(
            epoch_seq=target_epoch,
            label=label,
            raw_deltas=[],
            parent_epoch=parent_epoch,
        )
        switch_receipt = None
        if payload.get("auto_switch"):
            cur_ver = self.store.active_state().active_version
            switch_receipt = self.registry.switch_epoch(
                target_epoch=target_epoch,
                expected_version=cur_ver,
                reason="AUTO_SWITCH_AFTER_INGEST",
            ).to_dict()
        elif target_epoch == self.store.active_state().active_epoch:
            self.segment.get_active_segment(force_rebuild=True)

        return {
            "ingest": ingest_report.to_dict(),
            "staged_snapshot": stage_summary.to_dict(),
            "switch_receipt": switch_receipt,
        }

    def cancel_swell_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        if "events" in payload:
            raw_events = payload["events"]
        elif "hull_name" in payload:
            raw_events = [payload]
        else:
            raise InvalidPayloadError("Cancel payload must contain 'events' list or a swell event object.")
        if not isinstance(raw_events, list):
            raise InvalidPayloadError("'events' must be a list of swell events.")

        report = self.swell.process_cancellations(raw_events)
        self.segment.invalidate_for_config("__EVICT_ALL__")
        self.seek_svc.invalidate_for_config("__EVICT_ALL__")
        return {
            "cancellation": report.to_dict(),
            "active_tombstone_count": len(self.swell.list_tombstones()),
        }

    def switch_snapshot_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        target_epoch, expected_ver, reason = parse_switch_request(payload, is_rollback=False)
        receipt = self.registry.switch_epoch(target_epoch, expected_ver, reason=reason)
        return receipt.to_dict()

    def rollback_snapshot_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        target_epoch, expected_ver, reason = parse_switch_request(payload, is_rollback=True)
        receipt = self.registry.rollback_epoch(target_epoch, expected_ver, reason=reason)
        return receipt.to_dict()

    def seek_and_rank_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        seek_res = self.seek_svc.seek(payload)
        extra_padding = int(payload.get("extra_padding", 0))
        ranked_res = self.rank.rank_seek_result(seek_res, extra_padding=extra_padding)
        voucher = None
        if payload.get("record_voucher", True):
            tombstones = self.swell.list_tombstones()
            voucher = self.dispatch.record_voucher(
                voucher_kind="DISPATCH_VIEW",
                ranked_result=ranked_res,
                tombstones=tombstones,
                reason_summary=ranked_res.reason_code,
            ).to_dict()
        return {
            "seek": seek_res.to_dict(),
            "ranked": ranked_res.to_dict(),
            "voucher": voucher,
        }

    def query_dispatch_archive(
        self,
        epoch_seq: int | None = None,
        export_json: bool = False,
        export_path: str | Path | None = None,
    ) -> dict[str, Any]:
        archive = self.dispatch.query_archive(epoch_seq=epoch_seq)
        out: dict[str, Any] = archive.to_dict()
        if export_json:
            receipt = self.dispatch.export_archive_json(
                export_path=export_path,
                epoch_seq=epoch_seq,
            )
            out["export_receipt"] = receipt.to_dict()
        return out


def dispatch_request(
    engine: SubseaRovEngine,
    method: str,
    raw_path: str,
    body_bytes: bytes = b"",
) -> tuple[int, dict[str, Any]]:
    """Pure HTTP router usable in-process for deterministic testing and live ThreadingHTTPServer."""
    parsed = urlparse(raw_path)
    path = parsed.path
    qs = parse_qs(parsed.query)
    upper_method = method.upper()

    try:
        if upper_method == "GET" and path == "/healthz":
            return HTTPStatus.OK, engine.health()
        if upper_method == "GET" and path == "/routes":
            return HTTPStatus.OK, {"service": "subsea_rov_index", "routes": ROUTE_CATALOG}
        if upper_method == "GET" and path == "/api/rov/dispatch":
            epoch_arg = qs.get("epoch", [None])[0]
            epoch_seq = int(epoch_arg) if epoch_arg is not None else None
            export_flag = qs.get("export", ["0"])[0] in ("1", "true", "yes")
            return HTTPStatus.OK, engine.query_dispatch_archive(
                epoch_seq=epoch_seq,
                export_json=export_flag,
            )

        if upper_method == "POST":
            if not body_bytes:
                raise InvalidPayloadError("Request body cannot be empty.")
            try:
                payload = json.loads(body_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise InvalidPayloadError(f"Malformed JSON request body: {exc}") from exc
            if not isinstance(payload, dict):
                raise InvalidPayloadError("Request JSON root must be an object.")

            if path == "/api/rov/delta":
                return HTTPStatus.OK, engine.ingest_delta_payload(payload)
            if path == "/api/rov/cancel":
                return HTTPStatus.OK, engine.cancel_swell_payload(payload)
            if path == "/api/rov/snap/switch":
                return HTTPStatus.OK, engine.switch_snapshot_payload(payload)
            if path == "/api/rov/snap/rollback":
                return HTTPStatus.OK, engine.rollback_snapshot_payload(payload)
            if path == "/api/rov/seek":
                return HTTPStatus.OK, engine.seek_and_rank_payload(payload)

        return HTTPStatus.NOT_FOUND, {
            "error_code": "ERR_ROUTE_NOT_FOUND",
            "message": f"Unsupported route: {upper_method} {path}",
        }
    except SubseaRovError as exc:
        return HTTPStatus.BAD_REQUEST, exc.to_dict()
    except ValueError as exc:
        return HTTPStatus.BAD_REQUEST, {
            "error_code": "ERR_INVALID_PAYLOAD",
            "message": str(exc),
        }


def make_handler(engine: SubseaRovEngine) -> type[BaseHTTPRequestHandler]:
    class SubseaRovRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            status_code, payload = dispatch_request(engine, "GET", self.path)
            self._send_json(status_code, payload)

        def do_POST(self) -> None:
            raw_len = self.headers.get("Content-Length", "0")
            try:
                content_len = int(raw_len)
            except ValueError:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error_code": "ERR_INVALID_PAYLOAD", "message": "Invalid Content-Length header."},
                )
                return
            body = self.rfile.read(content_len) if content_len > 0 else b""
            status_code, payload = dispatch_request(engine, "POST", self.path, body)
            self._send_json(status_code, payload)

        def log_message(self, format: str, *args: Any) -> None:
            return

    return SubseaRovRequestHandler


def create_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    db_path: str | Path | None = None,
) -> tuple[ThreadingHTTPServer, SubseaRovEngine]:
    engine = SubseaRovEngine(db_path=db_path)
    httpd = ThreadingHTTPServer((host, port), make_handler(engine))
    return httpd, engine


def main() -> None:
    host = os.environ.get("SRI_HOST", "0.0.0.0")
    port = int(os.environ.get("SRI_PORT", "8000"))
    db_path = os.environ.get("SRI_DB_PATH", "data/subsea_rov_index.sqlite3")
    httpd, engine = create_server(host=host, port=port, db_path=db_path)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
        engine.close()


if __name__ == "__main__":
    main()
