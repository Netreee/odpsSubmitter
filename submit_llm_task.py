#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any

from odps import ODPS


ROOT = Path(__file__).resolve().parents[1]
ODPS_ENV = ROOT / "odps_integration" / ".env"
PROMPT_PATH = ROOT / "prompts" / "tagging" / "formal_tag_v0_6_direct_frozen.md"
DEFAULT_OUT_ROOT = ROOT / "data" / "odps_label_submitter"


def load_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    with path.open("r", encoding="utf-8") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def pick(name: str, env_file: dict[str, str], default: str | None = None) -> str | None:
    return os.environ.get(name) or env_file.get(name) or default


def make_odps() -> ODPS:
    env = load_env_file(ODPS_ENV)
    project = pick("ODPS_PROJECT", env)
    endpoint = pick("ODPS_ENDPOINT", env)
    access_id = pick("ODPS_ACCESS_ID", env) or pick("ALIBABA_CLOUD_ACCESS_KEY_ID", env)
    secret = pick("ODPS_ACCESS_KEY_SECRET", env) or pick("ALIBABA_CLOUD_ACCESS_KEY_SECRET", env)
    if not all([project, endpoint, access_id, secret]):
        raise SystemExit("Missing ODPS config in odps_integration/.env or environment.")
    return ODPS(access_id, secret, project=project, endpoint=endpoint)


def record_to_dict(record: Any) -> dict[str, Any]:
    names = [col.name for col in record._columns]
    return {name: record[idx] for idx, name in enumerate(names)}


def run_sql(odps: ODPS, sql: str) -> list[dict[str, Any]]:
    inst = odps.execute_sql(sql)
    inst.wait_for_success()
    rows: list[dict[str, Any]] = []
    with inst.open_reader() as reader:
        for record in reader:
            rows.append(record_to_dict(record))
    return rows


def execute_sql(odps: ODPS, sql: str) -> None:
    inst = odps.execute_sql(sql)
    inst.wait_for_success()


def sql_quote(value: str) -> str:
    return "'" + value.replace("'", "\\'") + "'"


def json_default(value: Any) -> str:
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def write_json(path: Path, obj: Any) -> None:
    path.write_text(
        json.dumps(obj, ensure_ascii=False, indent=2, default=json_default) + "\n",
        encoding="utf-8",
    )


def write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False, default=json_default) + "\n")


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def source_hash(source_path_key: str) -> str:
    return hashlib.md5(source_path_key.encode("utf-8")).hexdigest()[:10]


def material_id(source_path_key: str, row_index: Any) -> str:
    raw = f"{source_path_key}#{row_index}"
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


def token_estimate(content: str, language: str | None) -> int:
    if not content:
        return 0
    if (language or "").lower() in {"zh", "cn", "chinese"}:
        return max(1, len(content) // 2)
    return max(1, len(content) // 4)


def require_run_args(args: argparse.Namespace) -> None:
    if args.from_dir:
        return
    missing = []
    if not args.run_id:
        missing.append("--run-id")
    if not args.label_version:
        missing.append("--label-version")
    if missing:
        raise SystemExit("Missing required production args: " + ", ".join(missing))
    if args.row_limit > 0 and not args.allow_partial_source:
        raise SystemExit(
            "--row-limit only submits part of a source. Add --allow-partial-source for smoke/debug runs."
        )


def find_claimed_sources(odps: ODPS, args: argparse.Namespace) -> list[dict[str, Any]]:
    source_filter = ""
    if args.source_path_key:
        source_filter = f"  AND source_path_key = {sql_quote(args.source_path_key)}"
    sql = f"""
SELECT
  source_path_key,
  source_path,
  row_count,
  status,
  local_path,
  error_msg,
  created_at,
  updated_at
FROM label_source_task
WHERE run_id = {sql_quote(args.run_id)}
  AND label_version = {sql_quote(args.label_version)}
  AND status = 'CLAIMED'
{source_filter}
ORDER BY source_path_key
LIMIT {int(args.source_limit)}
"""
    rows = run_sql(odps, sql)
    for row in rows:
        row["source_file"] = row.get("source_path_key")
        row["source_file_id"] = ""
    return rows


def ensure_task_source_exists(odps: ODPS, *, run_id: str, label_version: str, source_path_key: str) -> None:
    sql = f"""
SELECT COUNT(1) AS cnt
FROM label_source_task
WHERE run_id = {sql_quote(run_id)}
  AND label_version = {sql_quote(label_version)}
  AND source_path_key = {sql_quote(source_path_key)}
"""
    rows = run_sql(odps, sql)
    if not rows or int(rows[0]["cnt"] or 0) == 0:
        raise SystemExit(
            f"label_source_task row not found: run_id={run_id}, "
            f"label_version={label_version}, source_path_key={source_path_key}"
        )


def update_label_source_status(
    odps: ODPS,
    *,
    run_id: str,
    label_version: str,
    source_path_key: str,
    status: str,
    local_path: str,
    error_msg: str = "",
) -> None:
    ensure_task_source_exists(
        odps,
        run_id=run_id,
        label_version=label_version,
        source_path_key=source_path_key,
    )
    sql = f"""
INSERT OVERWRITE TABLE label_source_task
PARTITION (run_id={sql_quote(run_id)}, label_version={sql_quote(label_version)})
SELECT
  source_path_key,
  source_path,
  row_count,
  CASE
    WHEN source_path_key = {sql_quote(source_path_key)} THEN {sql_quote(status)}
    ELSE status
  END AS status,
  CASE
    WHEN source_path_key = {sql_quote(source_path_key)} THEN {sql_quote(local_path)}
    ELSE local_path
  END AS local_path,
  CASE
    WHEN source_path_key = {sql_quote(source_path_key)} THEN {sql_quote(error_msg[:3000])}
    ELSE error_msg
  END AS error_msg,
  created_at,
  CASE
    WHEN source_path_key = {sql_quote(source_path_key)} THEN GETDATE()
    ELSE updated_at
  END AS updated_at
FROM label_source_task
WHERE run_id = {sql_quote(run_id)}
  AND label_version = {sql_quote(label_version)}
"""
    execute_sql(odps, sql)


def existing_task_state_count(
    odps: ODPS,
    *,
    run_id: str,
    label_version: str,
    source_path_key: str,
) -> int:
    sql = f"""
SELECT COUNT(1) AS cnt
FROM material_profile_label_task
WHERE run_id = {sql_quote(run_id)}
  AND label_version = {sql_quote(label_version)}
  AND source_path_key = {sql_quote(source_path_key)}
"""
    rows = run_sql(odps, sql)
    if not rows:
        return 0
    return int(rows[0]["cnt"] or 0)


def export_materials(odps: ODPS, source: dict[str, Any], row_limit: int) -> list[dict[str, Any]]:
    source_key = str(source["source_path_key"])
    row_filter = ""
    if row_limit > 0:
        row_filter = f"  AND row_index < {int(row_limit)}"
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
WHERE source_path_key = {sql_quote(source_key)}
{row_filter}
"""
    rows = run_sql(odps, sql)
    out: list[dict[str, Any]] = []
    for row in rows:
        row["material_id"] = material_id(source_key, row.get("row_index"))
        row["source_file"] = source_key
        row["source_file_id"] = source.get("source_file_id") or ""
        row["token_count_estimate"] = token_estimate(str(row.get("content") or ""), row.get("language"))
        out.append(row)
    out.sort(key=lambda x: int(x.get("row_index") or 0))
    return out


def build_user_input(row: dict[str, Any], max_content_chars: int) -> str:
    metadata = {
        "material_id": row.get("material_id"),
        "source_file": row.get("source_file"),
        "source_path_key": row.get("source_path_key"),
        "row_index": row.get("row_index"),
        "data_family": row.get("data_family"),
        "language": row.get("language"),
        "content_length": row.get("content_length"),
        "score": row.get("score"),
        "score_bucket": row.get("score_bucket"),
        "corpus_source": row.get("corpus_source"),
        "source_group": row.get("source_group"),
    }
    content = str(row.get("content") or "")
    if max_content_chars > 0:
        content = content[:max_content_chars]
    return (
        "请给下面这一条材料做 formal tag 打标。\n\n"
        "metadata:\n"
        + json.dumps(metadata, ensure_ascii=False, default=json_default)
        + "\n\ncontent:\n"
        + content
    )


def build_submit_payload(
    rows: list[dict[str, Any]],
    *,
    job_id: str,
    tasktype: str,
    model: str,
    max_content_chars: int,
    max_output_tokens: int,
    reasoning_effort: str,
    priority: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    instructions = PROMPT_PATH.read_text(encoding="utf-8")
    tasks: list[dict[str, Any]] = []
    task_meta: list[dict[str, Any]] = []
    for idx, row in enumerate(rows):
        task_id = f"{job_id}_{idx:05d}_{row['material_id'][:8]}"
        tasks.append(
            {
                "taskId": task_id,
                "tokenStatMode": "b",
                "taskType": tasktype,
                "requestBody": {
                    "model": model,
                    "instructions": instructions,
                    "input": [
                        {
                            "role": "user",
                            "content": [{"type": "input_text", "text": build_user_input(row, max_content_chars)}],
                        }
                    ],
                    "max_output_tokens": max_output_tokens,
                    "stream": False,
                    "reasoning": {"effort": reasoning_effort, "summary": "auto"},
                },
            }
        )
        task_meta.append(
            {
                "source_path_key": row.get("source_path_key"),
                "material_id": row.get("material_id"),
                "row_index": row.get("row_index"),
                "job_id": job_id,
                "task_id": task_id,
            }
        )
    return {"jobId": job_id, "priority": priority, "tasks": tasks}, task_meta


def auth_from_env() -> str:
    auth = os.environ.get("TAGGING_API_AUTH") or ""
    if not auth and os.environ.get("TAGGING_API_KEY"):
        auth = "Bearer " + os.environ["TAGGING_API_KEY"]
    if not auth:
        raise SystemExit("Missing TAGGING_API_AUTH or TAGGING_API_KEY. Do not write keys into files.")
    if not auth.lower().startswith("bearer "):
        auth = "Bearer " + auth
    return auth


def request_json(method: str, url: str, headers: dict[str, str], body: dict[str, Any] | None, timeout: int) -> dict[str, Any]:
    data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            text = resp.read().decode("utf-8")
            return {"_http_status": resp.status, **json.loads(text)}
    except urllib.error.HTTPError as exc:
        text = exc.read().decode("utf-8", errors="replace")
        return {"_http_status": exc.code, "_error_text": text}


def submit_async(args: argparse.Namespace, payload: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    headers = {
        "Authorization": auth_from_env(),
        "Content-Type": "application/json",
        "tasktype": args.tasktype,
        "tokenstatmode": "b",
        "created_by": args.created_by,
        "task_level": args.task_level,
    }
    response = request_json(
        "POST",
        args.api_base.rstrip("/") + "/external/v1/responses/tasks",
        headers,
        payload,
        timeout=args.timeout,
    )
    write_json(out_dir / "submit_response.json", response)
    if response.get("_http_status") != 200 or response.get("code") != 0:
        raise RuntimeError(f"Submit failed: http={response.get('_http_status')} code={response.get('code')}")
    return response


def poll_job(args: argparse.Namespace, job_id: str, out_dir: Path) -> None:
    headers = {
        "Authorization": auth_from_env(),
        "Content-Type": "application/json",
        "tasktype": args.tasktype,
        "tokenstatmode": "b",
        "created_by": args.created_by,
        "task_level": args.task_level,
    }
    log_path = out_dir / "job_polls.jsonl"
    deadline = time.time() + args.max_wait_seconds
    while True:
        response = request_json(
            "GET",
            args.api_base.rstrip("/") + f"/external/v1/responses/jobs/{job_id}",
            headers,
            None,
            timeout=30,
        )
        data = response.get("data") or {}
        row = {
            "time": datetime.now().isoformat(timespec="seconds"),
            "http_status": response.get("_http_status"),
            "status": data.get("status"),
            "totalTasks": data.get("totalTasks"),
            "successCount": data.get("successCount"),
            "failedCount": data.get("failedCount"),
        }
        with log_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
        print(json.dumps(row, ensure_ascii=False), flush=True)
        if data.get("status") == "DONE":
            return
        total = data.get("totalTasks")
        if total is not None and (data.get("successCount") or 0) + (data.get("failedCount") or 0) >= total:
            return
        if time.time() > deadline:
            return
        time.sleep(args.poll_seconds)


def ensure_partition(odps: ODPS, table_name: str, run_id: str, label_version: str) -> None:
    table = odps.get_table(table_name)
    table.create_partition(
        f"run_id={run_id},label_version={label_version}",
        if_not_exists=True,
    )


def write_material_profile_label_task(
    odps: ODPS,
    *,
    task_meta: list[dict[str, Any]],
    run_id: str,
    label_version: str,
) -> int:
    if not task_meta:
        return 0
    ensure_partition(odps, "material_profile_label_task", run_id, label_version)
    created_at = datetime.now()
    records = []
    for row in task_meta:
        records.append(
            (
                str(row.get("source_path_key") or ""),
                str(row.get("material_id") or ""),
                int(row.get("row_index") or 0),
                str(row.get("job_id") or ""),
                str(row.get("task_id") or ""),
                str(row.get("ds") or ""),
                str(row.get("pt") or ""),
                created_at,
            )
        )
    odps.write_table(
        "material_profile_label_task",
        records,
        partition=f"run_id={run_id},label_version={label_version}",
    )
    return len(records)


def persist_submitted_state(
    args: argparse.Namespace,
    *,
    odps: ODPS,
    out_dir: Path,
    source: dict[str, Any],
    task_meta: list[dict[str, Any]],
) -> None:
    if args.skip_odps_task_state:
        return
    marker = out_dir / "odps_task_state_written.json"
    if marker.exists() and not args.force_write_odps_task_state:
        raise RuntimeError(f"ODPS task state already written: {marker}. Use --force-write-odps-task-state to write again.")
    source_path_key = str(source["source_path_key"])
    existing = existing_task_state_count(
        odps,
        run_id=args.run_id,
        label_version=args.label_version,
        source_path_key=source_path_key,
    )
    if existing:
        raise RuntimeError(
            f"material_profile_label_task already has {existing} rows for source_path_key={source_path_key}. "
            "Use a new run_id, or clean this source task state before retrying."
        )
    written = write_material_profile_label_task(
        odps,
        task_meta=task_meta,
        run_id=args.run_id,
        label_version=args.label_version,
    )
    update_label_source_status(
        odps,
        run_id=args.run_id,
        label_version=args.label_version,
        source_path_key=source_path_key,
        status="SUBMITTED",
        local_path=str((out_dir / "exported_materials.jsonl").resolve()),
    )
    write_json(
        marker,
        {
            "written_at": datetime.now().isoformat(timespec="seconds"),
            "run_id": args.run_id,
            "label_version": args.label_version,
            "source_path_key": source_path_key,
            "material_profile_label_task_rows": written,
            "label_source_task_status": "SUBMITTED",
        },
    )
    print(json.dumps({"odps_task_state_written": True, "rows": written, "status": "SUBMITTED"}, ensure_ascii=False), flush=True)


def submit_existing_dir(args: argparse.Namespace) -> None:
    out_dir = Path(args.from_dir)
    manifest = json.loads((out_dir / "run_manifest.json").read_text(encoding="utf-8"))
    source = json.loads((out_dir / "source_manifest.json").read_text(encoding="utf-8"))
    payload = json.loads((out_dir / "submit_payload.json").read_text(encoding="utf-8"))
    task_meta = read_jsonl(out_dir / "task_meta.jsonl")

    args.run_id = manifest["run_id"]
    args.label_version = manifest["label_version"]
    print(json.dumps({"from_dir": str(out_dir), "job_id": manifest["job_id"], "tasks": len(payload.get("tasks") or [])}, ensure_ascii=False), flush=True)
    if args.dry_run:
        print(json.dumps({"dry_run": True, "message": "existing payload loaded but not submitted"}, ensure_ascii=False), flush=True)
        return

    odps = make_odps()
    if not args.skip_odps_task_state:
        update_label_source_status(
            odps,
            run_id=args.run_id,
            label_version=args.label_version,
            source_path_key=str(source["source_path_key"]),
            status="SUBMITTING",
            local_path=str(out_dir.resolve()),
        )
    response = submit_async(args, payload, out_dir)
    print(json.dumps({"submitted": True, "response": response}, ensure_ascii=False), flush=True)
    persist_submitted_state(args, odps=odps, out_dir=out_dir, source=source, task_meta=task_meta)
    if not args.submit_only:
        poll_job(args, manifest["job_id"], out_dir)


def process_source(args: argparse.Namespace, odps: ODPS, source: dict[str, Any]) -> None:
    source_path_key = str(source["source_path_key"])
    source_dir = Path(args.out_root) / args.run_id / source_hash(source_path_key)
    source_dir.mkdir(parents=True, exist_ok=True)

    rows = export_materials(odps, source, args.row_limit)
    if not rows:
        raise RuntimeError(f"No rows exported for source_path_key={source_path_key}")

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    job_id = f"{args.run_id}_{args.tasktype}_{source_hash(source_path_key)}_{stamp}"
    payload, task_meta = build_submit_payload(
        rows,
        job_id=job_id,
        tasktype=args.tasktype,
        model=args.model,
        max_content_chars=args.max_content_chars,
        max_output_tokens=args.max_output_tokens,
        reasoning_effort=args.reasoning_effort,
        priority=args.priority,
    )
    pt = datetime.now().strftime("%Y%m%d")
    for meta in task_meta:
        meta["ds"] = args.created_by
        meta["pt"] = pt
        meta["run_id"] = args.run_id
        meta["label_version"] = args.label_version

    manifest = {
        "run_id": args.run_id,
        "label_version": args.label_version,
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "mode": "all" if args.row_limit == 0 else f"first_{args.row_limit}_rows",
        "source_path_key": source_path_key,
        "source_path": source.get("source_path"),
        "source_row_count": source.get("row_count"),
        "exported_rows": len(rows),
        "job_id": job_id,
        "tasktype": args.tasktype,
        "model": args.model,
        "created_by": args.created_by,
        "pt": pt,
    }
    write_json(source_dir / "source_manifest.json", source)
    write_jsonl(source_dir / "exported_materials.jsonl", rows)
    write_json(source_dir / "submit_payload.json", payload)
    write_jsonl(source_dir / "task_meta.jsonl", task_meta)
    write_json(source_dir / "run_manifest.json", manifest)

    print(json.dumps({"out_dir": str(source_dir), **manifest}, ensure_ascii=False), flush=True)
    if args.dry_run:
        print(json.dumps({"dry_run": True, "message": "payload generated but not submitted"}, ensure_ascii=False), flush=True)
        return

    if not args.skip_odps_task_state:
        update_label_source_status(
            odps,
            run_id=args.run_id,
            label_version=args.label_version,
            source_path_key=source_path_key,
            status="SUBMITTING",
            local_path=str(source_dir.resolve()),
        )
    try:
        response = submit_async(args, payload, source_dir)
        print(json.dumps({"submitted": True, "response": response}, ensure_ascii=False), flush=True)
        persist_submitted_state(args, odps=odps, out_dir=source_dir, source=source, task_meta=task_meta)
    except Exception as exc:
        if not args.skip_odps_task_state:
            update_label_source_status(
                odps,
                run_id=args.run_id,
                label_version=args.label_version,
                source_path_key=source_path_key,
                status="SUBMIT_FAILED",
                local_path=str(source_dir.resolve()),
                error_msg=str(exc),
            )
        raise

    if not args.submit_only:
        poll_job(args, job_id, source_dir)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Submit claimed ODPS material labeling tasks to async LLM.")
    parser.add_argument("--from-dir", default="", help="Submit or poll an existing source output directory.")
    parser.add_argument("--run-id", default="", help="label_source_task partition run_id.")
    parser.add_argument("--label-version", default="", help="label_source_task partition label_version.")
    parser.add_argument("--source-path-key", default="", help="Optional exact source_path_key to submit.")
    parser.add_argument("--source-limit", type=int, default=1, help="How many CLAIMED sources to consume in this run.")
    parser.add_argument("--row-limit", type=int, default=0, help="0 means all rows in the source partition.")
    parser.add_argument("--allow-partial-source", action="store_true", help="Allow --row-limit > 0 for smoke/debug runs.")
    parser.add_argument("--out-root", default=str(DEFAULT_OUT_ROOT))
    parser.add_argument("--api-base", default="http://47.77.193.155:10003/api")
    parser.add_argument("--model", default="gpt-5.4")
    parser.add_argument("--tasktype", default="label_tree_formal_v0_6")
    parser.add_argument("--created-by", default="ryan")
    parser.add_argument("--task-level", default="easy")
    parser.add_argument("--priority", type=int, default=20)
    parser.add_argument("--max-content-chars", type=int, default=0, help="0 means full content.")
    parser.add_argument("--max-output-tokens", type=int, default=2600)
    parser.add_argument("--reasoning-effort", default="low")
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--submit-only", action="store_true")
    parser.add_argument("--skip-odps-task-state", action="store_true", help="Do not write material_profile_label_task or mark SUBMITTED.")
    parser.add_argument("--force-write-odps-task-state", action="store_true", help="Ignore the local marker file only; existing ODPS task rows still fail.")
    parser.add_argument("--poll-seconds", type=float, default=10.0)
    parser.add_argument("--max-wait-seconds", type=int, default=600)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    require_run_args(args)

    if args.from_dir:
        submit_existing_dir(args)
        return

    odps = make_odps()
    sources = find_claimed_sources(odps, args)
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
