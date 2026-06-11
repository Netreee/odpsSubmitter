#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import submit_llm_task as base


DEFAULT_OUT_ROOT = base.ROOT / "data" / "odps_label_submitter_batched"


def export_materials_range(
    odps: Any,
    source: dict[str, Any],
    row_start: int,
    row_end: int,
) -> list[dict[str, Any]]:
    source_key = str(source["source_path_key"])
    sql = f"""
SELECT
  document_id,
  source_path,
  row_index,
  data_family,
  language,
  content,
  content_length,
  score,
  score_bucket,
  corpus_hashcode,
  corpus_source,
  corpus_pt,
  corpus_create_date,
  corpus_stage,
  corpus_cate_level1,
  corpus_cate_level2,
  source_group,
  source_path_key
FROM v2_corpus_main_v4
WHERE source_path_key = {base.sql_quote(source_key)}
  AND row_index >= {int(row_start)}
  AND row_index < {int(row_end)}
"""
    rows = base.run_sql(odps, sql)
    out: list[dict[str, Any]] = []
    for row in rows:
        row["material_id"] = base.material_id(source_key, row.get("row_index"))
        row["source_file"] = source_key
        row["source_file_id"] = source.get("source_file_id") or ""
        row["token_count_estimate"] = base.token_estimate(str(row.get("content") or ""), row.get("language"))
        out.append(row)
    out.sort(key=lambda x: int(x.get("row_index") or 0))
    return out


def validate_args(args: argparse.Namespace) -> None:
    missing = []
    if not args.run_id:
        missing.append("--run-id")
    if not args.label_version:
        missing.append("--label-version")
    if missing:
        raise SystemExit("Missing required production args: " + ", ".join(missing))
    if args.batch_size <= 0:
        raise SystemExit("--batch-size must be positive.")
    if args.max_rows_per_source > 0 and not args.allow_partial_source:
        raise SystemExit("--max-rows-per-source is partial. Add --allow-partial-source for smoke/debug runs.")
    if args.dry_run and args.max_batches_per_source <= 0:
        raise SystemExit("--dry-run requires --max-batches-per-source to avoid exporting a huge source accidentally.")


def batch_ranges(row_count: int, batch_size: int, max_rows: int, max_batches: int) -> list[tuple[int, int]]:
    stop = row_count
    if max_rows > 0:
        stop = min(stop, max_rows)
    ranges: list[tuple[int, int]] = []
    start = 0
    while start < stop:
        end = min(start + batch_size, stop)
        ranges.append((start, end))
        if max_batches > 0 and len(ranges) >= max_batches:
            break
        start = end
    return ranges


def write_batch_files(
    *,
    source_dir: Path,
    batch_id: str,
    source: dict[str, Any],
    rows: list[dict[str, Any]],
    payload: dict[str, Any],
    task_meta: list[dict[str, Any]],
    manifest: dict[str, Any],
) -> Path:
    batch_dir = source_dir / batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)
    base.write_json(batch_dir / "source_manifest.json", source)
    base.write_jsonl(batch_dir / "exported_materials.jsonl", rows)
    base.write_json(batch_dir / "submit_payload.json", payload)
    base.write_jsonl(batch_dir / "task_meta.jsonl", task_meta)
    base.write_json(batch_dir / "batch_manifest.json", manifest)
    return batch_dir


def process_source(args: argparse.Namespace, odps: Any, source: dict[str, Any]) -> None:
    source_path_key = str(source["source_path_key"])
    source_dir = Path(args.out_root) / args.run_id / base.source_hash(source_path_key)
    source_dir.mkdir(parents=True, exist_ok=True)

    existing = base.existing_task_state_count(
        odps,
        run_id=args.run_id,
        label_version=args.label_version,
        source_path_key=source_path_key,
    )
    if existing:
        raise RuntimeError(
            f"material_profile_label_task already has {existing} rows for source_path_key={source_path_key}. "
            "Use a new run_id or clean this source before retrying."
        )

    row_count = int(source.get("row_count") or 0)
    ranges = batch_ranges(
        row_count=row_count,
        batch_size=args.batch_size,
        max_rows=args.max_rows_per_source,
        max_batches=args.max_batches_per_source,
    )
    if not ranges:
        raise RuntimeError(f"No batch ranges generated for source_path_key={source_path_key}, row_count={row_count}")

    source_manifest = {
        "run_id": args.run_id,
        "label_version": args.label_version,
        "source_path_key": source_path_key,
        "source_path": source.get("source_path"),
        "source_row_count": row_count,
        "batch_size": args.batch_size,
        "planned_batches": len(ranges),
        "max_rows_per_source": args.max_rows_per_source,
        "max_batches_per_source": args.max_batches_per_source,
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "dry_run": args.dry_run,
    }
    base.write_json(source_dir / "source_run_manifest.json", source_manifest)
    print(json.dumps({"source": source_path_key, "planned_batches": len(ranges), "row_count": row_count}, ensure_ascii=False), flush=True)

    if not args.dry_run:
        base.update_label_source_status(
            odps,
            run_id=args.run_id,
            label_version=args.label_version,
            source_path_key=source_path_key,
            status="SUBMITTING",
            local_path=str(source_dir.resolve()),
        )

    submitted_rows = 0
    submitted_batches = 0
    try:
        for batch_index, (row_start, row_end) in enumerate(ranges):
            rows = export_materials_range(odps, source, row_start, row_end)
            if not rows:
                print(json.dumps({"batch": batch_index, "row_start": row_start, "row_end": row_end, "rows": 0, "skipped": True}, ensure_ascii=False), flush=True)
                continue

            stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            batch_id = f"batch_{batch_index:06d}_r{row_start}_{row_end}"
            job_id = f"{args.run_id}_{args.tasktype}_{base.source_hash(source_path_key)}_b{batch_index:06d}_{stamp}"
            payload, task_meta = base.build_submit_payload(
                rows,
                job_id=job_id,
                tasktype=args.tasktype,
                model=args.model,
                max_content_chars=args.max_content_chars,
                max_output_tokens=args.max_output_tokens,
                reasoning_effort=args.reasoning_effort,
                priority=args.priority,
            )
            submit_pt = args.submit_pt or datetime.now().strftime("%Y%m%d")
            for meta in task_meta:
                meta["ds"] = args.created_by
                meta["pt"] = submit_pt
                meta["run_id"] = args.run_id
                meta["label_version"] = args.label_version

            manifest = {
                "run_id": args.run_id,
                "label_version": args.label_version,
                "source_path_key": source_path_key,
                "batch_index": batch_index,
                "row_start": row_start,
                "row_end": row_end,
                "exported_rows": len(rows),
                "job_id": job_id,
                "tasktype": args.tasktype,
                "model": args.model,
                "created_by": args.created_by,
                "pt": submit_pt,
                "created_at": datetime.now().isoformat(timespec="seconds"),
            }
            batch_dir = write_batch_files(
                source_dir=source_dir,
                batch_id=batch_id,
                source=source,
                rows=rows,
                payload=payload,
                task_meta=task_meta,
                manifest=manifest,
            )
            print(json.dumps({"batch_dir": str(batch_dir), **manifest}, ensure_ascii=False), flush=True)

            if args.dry_run:
                continue

            response = base.submit_async(args, payload, batch_dir)
            base.write_json(batch_dir / "submit_response.json", response)
            written = base.write_material_profile_label_task(
                odps,
                task_meta=task_meta,
                run_id=args.run_id,
                label_version=args.label_version,
            )
            submitted_rows += written
            submitted_batches += 1
            print(json.dumps({"submitted": True, "batch_index": batch_index, "rows": written}, ensure_ascii=False), flush=True)
            if args.sleep_seconds > 0:
                time.sleep(args.sleep_seconds)

        if args.dry_run:
            print(json.dumps({"dry_run": True, "message": "payloads generated but not submitted"}, ensure_ascii=False), flush=True)
            return

        if submitted_rows <= 0:
            raise RuntimeError(f"No rows submitted for source_path_key={source_path_key}")

        base.update_label_source_status(
            odps,
            run_id=args.run_id,
            label_version=args.label_version,
            source_path_key=source_path_key,
            status="SUBMITTED",
            local_path=str(source_dir.resolve()),
        )
        base.write_json(
            source_dir / "source_submit_summary.json",
            {
                **source_manifest,
                "submitted_batches": submitted_batches,
                "submitted_rows": submitted_rows,
                "finished_at": datetime.now().isoformat(timespec="seconds"),
                "label_source_task_status": "SUBMITTED",
            },
        )
        print(json.dumps({"source": source_path_key, "status": "SUBMITTED", "submitted_rows": submitted_rows, "submitted_batches": submitted_batches}, ensure_ascii=False), flush=True)
    except Exception as exc:
        if not args.dry_run:
            base.update_label_source_status(
                odps,
                run_id=args.run_id,
                label_version=args.label_version,
                source_path_key=source_path_key,
                status="SUBMIT_FAILED",
                local_path=str(source_dir.resolve()),
                error_msg=str(exc),
            )
        raise


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Submit CLAIMED ODPS material labeling tasks in multiple async LLM batches.")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--label-version", required=True)
    parser.add_argument("--source-path-key", default="", help="Optional exact source_path_key to submit.")
    parser.add_argument("--source-limit", type=int, default=1, help="How many CLAIMED sources to consume.")
    parser.add_argument("--batch-size", type=int, default=512, help="Rows per async job.")
    parser.add_argument("--max-rows-per-source", type=int, default=0, help="0 means all rows. >0 is smoke/debug only.")
    parser.add_argument("--max-batches-per-source", type=int, default=0, help="0 means all planned batches.")
    parser.add_argument("--allow-partial-source", action="store_true")
    parser.add_argument("--out-root", default=str(DEFAULT_OUT_ROOT))
    parser.add_argument("--api-base", default="http://47.77.193.155:10003/api")
    parser.add_argument("--model", default="gpt-5.4")
    parser.add_argument("--tasktype", default="label_tree_formal_v0_6")
    parser.add_argument("--created-by", default="ryan")
    parser.add_argument("--submit-pt", default="", help="new_chat_logs_v4 pt expected for collector. Defaults to today.")
    parser.add_argument("--task-level", default="easy")
    parser.add_argument("--priority", type=int, default=20)
    parser.add_argument("--max-content-chars", type=int, default=0, help="0 means full content.")
    parser.add_argument("--max-output-tokens", type=int, default=2600)
    parser.add_argument("--reasoning-effort", default="low")
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--sleep-seconds", type=float, default=0.0)
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    validate_args(args)
    odps = base.make_odps()
    sources = base.find_claimed_sources(odps, args)
    if not sources:
        detail = f"source_path_key={args.source_path_key}" if args.source_path_key else f"source_limit={args.source_limit}"
        raise SystemExit(
            f"No CLAIMED source found in label_source_task for run_id={args.run_id}, "
            f"label_version={args.label_version}, {detail}."
        )
    for source in sources:
        process_source(args, odps, source)


if __name__ == "__main__":
    main()
