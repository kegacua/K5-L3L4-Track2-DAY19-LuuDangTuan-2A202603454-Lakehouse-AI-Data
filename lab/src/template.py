"""Lab 19 drills for versioned LogiX-VN policy chunks and embeddings."""

from __future__ import annotations

import json
import tempfile
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional

from lakehouse_engine import (
    DeterministicMrlEmbedder,
    DirectPathTableReader,
    LocalIcebergCatalog,
    compute_chunk_hash,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"
POLICY_TABLE = "logix.policy_chunks"


def _warehouse_path(warehouse_dir: Optional[Path]) -> Path:
    # Keep an automatically created warehouse available for callers to inspect.
    return Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_"))


def _load_chunks(filename: str) -> List[Dict[str, Any]]:
    chunks = json.loads((RAW_DATA_DIR / filename).read_text(encoding="utf-8"))
    for chunk in chunks:
        chunk["chunk_hash"] = compute_chunk_hash(chunk["text"])
    return chunks


# M1: Time travel and run manifest
def build_run_manifest(
    run_id: str,
    table_name: str,
    snapshot_id: int,
    model_id: str = "Qwen3-Embedding-0.6B-LocalZeroKey",
    dimension: int = 64,
    prompt_version: str = "ops-assistant-v2.3",
    index_version: str = "cosine-mrl64-v1",
) -> Dict[str, Any]:
    """Pin the data snapshot and configuration for a reproducible run."""
    return {
        "run_id": run_id,
        "table": table_name,
        "snapshot_id": snapshot_id,
        "model_id": model_id,
        "dimension": dimension,
        "prompt_version": prompt_version,
        "index_version": index_version,
    }


def run_time_travel_proof(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Reconstruct the historical index input from the persisted manifest."""
    base_dir = _warehouse_path(warehouse_dir)
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table(POLICY_TABLE, format_version=2)
    snap_v1, _ = table.append_rows(_load_chunks("logix_corpus_v1.json"))

    manifest_path = base_dir / "run_manifest.json"
    manifest = build_run_manifest("run-20261202-1610-001", POLICY_TABLE, snap_v1)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    snap_v2 = table.replace_rows_by_key(_load_chunks("logix_corpus_v2_update.json"))
    pinned_run = json.loads(manifest_path.read_text(encoding="utf-8"))
    pinned_table = catalog.load_table(pinned_run["table"])
    historical_rows = pinned_table.read_rows(snapshot_id=pinned_run["snapshot_id"])
    latest_rows = pinned_table.read_rows()
    current_snapshot = pinned_table.current_snapshot_id

    return {
        "manifest_path": str(manifest_path),
        "snap_v1": snap_v1,
        "snap_v2": snap_v2,
        "current_snapshot_after_time_travel": current_snapshot,
        "historical_cod_text": next(row["text"] for row in historical_rows if row["chunk_id"] == "CHUNK-COD-01A"),
        "latest_cod_text": next(row["text"] for row in latest_rows if row["chunk_id"] == "CHUNK-COD-01A"),
        "historical_chunk_hashes": [row["chunk_hash"] for row in historical_rows],
        "read_did_not_rollback": current_snapshot == snap_v2,
    }


# M2: Direct metadata reads and catalog-managed writes
def run_direct_vs_catalog_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Try the same append directly and through the catalog."""
    catalog = LocalIcebergCatalog(_warehouse_path(warehouse_dir))
    table = catalog.create_table(POLICY_TABLE)
    rows = _load_chunks("logix_corpus_v1.json")
    initial_snapshot, _ = table.append_rows(rows)
    direct_reader = DirectPathTableReader(table.metadata_path)
    direct_read_count = len(direct_reader.read_rows())

    extra_text = "LogiX-VN catalog drill: verify a new chunk can be appended."
    extra_row = {
        **rows[0],
        "chunk_id": "CHUNK-CATALOG-DRILL",
        "text": extra_text,
        "chunk_hash": compute_chunk_hash(extra_text),
    }
    direct_write_blocked = False
    try:
        direct_reader.write_rows([extra_row])
    except PermissionError:
        direct_write_blocked = True

    catalog_table = catalog.load_table(POLICY_TABLE)
    appended_snapshot, _ = catalog_table.append_rows([extra_row])
    return {
        "direct_read_count": direct_read_count,
        "direct_write_blocked": direct_write_blocked,
        "catalog_count_after_write": len(catalog_table.read_rows()),
        "catalog_snapshot_advanced": appended_snapshot > initial_snapshot,
    }


# M3: Logical delete, snapshot expiration and physical cleanup
def run_delete_but_still_there_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Observe the recalled row and its data file at each stage of cleanup."""
    catalog = LocalIcebergCatalog(_warehouse_path(warehouse_dir))
    table = catalog.create_table(POLICY_TABLE, format_version=2)
    table.append_rows(_load_chunks("logix_corpus_v1.json"))
    recalled_chunk_id = "CHUNK-RECALL-01"
    prior_snapshot, recall_file = table.append_rows(_load_chunks("logix_recalled_chunk.json"))

    table.logical_delete([recalled_chunk_id])
    latest_rows = table.read_rows()
    prior_rows = table.read_rows(snapshot_id=prior_snapshot)
    exists_after_delete = recall_file.exists()

    table.expire_snapshots(keep_last=1)
    prior_snapshot_readable = True
    try:
        table.read_rows(snapshot_id=prior_snapshot)
    except KeyError:
        prior_snapshot_readable = False

    exists_after_expire = recall_file.exists()
    removed_orphans = table.remove_orphan_files()
    return {
        "present_in_latest": any(row["chunk_id"] == recalled_chunk_id for row in latest_rows),
        "present_in_prior_snapshot": any(row["chunk_id"] == recalled_chunk_id for row in prior_rows),
        "physical_file_exists_after_delete": exists_after_delete,
        "prior_snapshot_readable_after_expire": prior_snapshot_readable,
        "physical_file_exists_after_expire_before_orphan": exists_after_expire,
        "physical_file_exists_after_orphan_cleanup": recall_file.exists(),
        "removed_orphan_files": removed_orphans,
    }


# M4: Hash-keyed incremental embeddings
def reembed_incremental(
    chunks: List[Dict[str, Any]],
    existing_embeddings: List[Dict[str, Any]],
    embedder: DeterministicMrlEmbedder,
    model_id: str,
    dimension: int,
) -> List[Dict[str, Any]]:
    """Embed each missing content and configuration key once, preserving old rows."""
    embeddings = list(existing_embeddings)
    seen = {
        (str(row["chunk_hash"]), str(row["model_id"]), int(row["dimension"]))
        for row in existing_embeddings
    }
    model_id = str(model_id)
    dimension = int(dimension)
    for chunk in chunks:
        chunk_hash = str(chunk.get("chunk_hash") or compute_chunk_hash(chunk["text"]))
        key = (chunk_hash, model_id, dimension)
        if key in seen:
            continue

        embeddings.append({
            "chunk_hash": chunk_hash,
            "model_id": model_id,
            "dimension": dimension,
            "vector": embedder.embed(chunk["text"], dimension=dimension),
        })
        seen.add(key)

    return embeddings


def run_hash_keyed_reembed_drill() -> Dict[str, Any]:
    """Measure calls for the initial corpus, its update and a dimension cutover."""
    embedder = DeterministicMrlEmbedder()
    v1_chunks = _load_chunks("logix_corpus_v1.json")
    v2_chunks = _load_chunks("logix_corpus_v2_update.json")

    embs_v1 = reembed_incremental(v1_chunks, [], embedder, embedder.model_id, dimension=64)
    initial_calls = embedder.call_count

    embedder.reset_counter()
    embs_v2 = reembed_incremental(v2_chunks, embs_v1, embedder, embedder.model_id, dimension=64)
    incremental_calls = embedder.call_count

    embedder.reset_counter()
    embs_cutover = reembed_incremental(v2_chunks, embs_v2, embedder, embedder.model_id, dimension=128)
    cutover_calls = embedder.call_count

    dims_present = {int(row["dimension"]) for row in embs_cutover}
    return {
        "initial_embed_calls": initial_calls,
        "incremental_embed_calls": incremental_calls,
        "cutover_dim128_calls": cutover_calls,
        "total_embedding_rows": len(embs_cutover),
        "has_both_dim64_and_dim128": {64, 128}.issubset(dims_present),
    }


# M5: Partition pruning
def run_partition_pruning_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Group chunks by depot and region, then inspect the filtered scan plan."""
    catalog = LocalIcebergCatalog(_warehouse_path(warehouse_dir))
    table = catalog.create_table(
        "logix.policy_chunks_partitioned",
        partition_spec={"depot_buckets": 4, "region_truncate": 2},
    )
    chunks_by_location = defaultdict(list)
    for chunk in _load_chunks("logix_corpus_v1.json"):
        chunks_by_location[chunk["depot_id"], chunk["region"]].append(chunk)
    for chunks in chunks_by_location.values():
        table.append_rows(chunks)

    plan = table.explain_pruning(region_prefix="HN", depot_id="HN-CG")
    return {
        "total_files": plan["total_files"],
        "files_scanned": plan["files_scanned"],
        "files_pruned": plan["files_pruned"],
        "matched_chunk_ids": sorted(row["chunk_id"] for row in plan["matched_rows"]),
    }


# S1: Format v2 to v3 upgrade and deletion vector
def run_v2_to_v3_upgrade_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Read across the format upgrade after deleting a chunk through a sidecar."""
    catalog = LocalIcebergCatalog(_warehouse_path(warehouse_dir))
    table = catalog.create_table("logix.policy_v2_to_v3", format_version=2)
    snap_v2, _ = table.append_rows(_load_chunks("logix_corpus_v1.json"))
    table.upgrade_to_v3()
    snap_v3 = table.logical_delete(["CHUNK-SLA-04B"])

    v2_rows = table.read_rows(snapshot_id=snap_v2)
    v3_rows = table.read_rows(snapshot_id=snap_v3)
    sidecars = (table.table_dir / "puffin").glob("dv-*.json")
    return {
        "format_version_after_upgrade": table.format_version,
        "v2_snapshot_count": len(v2_rows),
        "v3_snapshot_count": len(v3_rows),
        "puffin_dv_created": any(path.is_file() for path in sidecars),
        "row_ids_present": bool(v3_rows) and all("_row_id" in row for row in v3_rows),
    }


def main() -> None:
    """Run every drill using disposable warehouses."""
    print("=== LAB 19 Smoke Run ===")
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        m1 = run_time_travel_proof(base / "m1")
        print(f"[M1 Time Travel]        read_did_not_rollback={m1['read_did_not_rollback']}")
        m2 = run_direct_vs_catalog_drill(base / "m2")
        print(f"[M2 Direct vs Catalog]  direct_write_blocked={m2['direct_write_blocked']}")
        m3 = run_delete_but_still_there_drill(base / "m3")
        print(
            f"[M3 Delete-Still-There] exists_after_delete={m3['physical_file_exists_after_delete']} "
            f"| exists_after_purge={m3['physical_file_exists_after_orphan_cleanup']}"
        )
        m4 = run_hash_keyed_reembed_drill()
        print(
            f"[M4 Hash Re-Embed]      initial={m4['initial_embed_calls']} "
            f"| incremental={m4['incremental_embed_calls']} "
            f"| cutover={m4['cutover_dim128_calls']}"
        )
        m5 = run_partition_pruning_drill(base / "m5")
        print(f"[M5 Partition Pruning]  files_pruned={m5['files_pruned']}")
        s1 = run_v2_to_v3_upgrade_drill(base / "s1")
        print(f"[S1 Iceberg v2 -> v3]   format_version={s1['format_version_after_upgrade']}")


if __name__ == "__main__":
    main()
