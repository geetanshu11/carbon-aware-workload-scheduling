"""Independent replay of committed source archives, with content-level comparisons."""

from pathlib import Path
import ast
import base64
import io
import json
import stat
import zipfile
import shutil
import uuid
import pandas as pd
from carbon_core import Config, digest, query, write_json
from carbon_ingest import replay

TABLE_ORDER = {
    "snapshots": "snapshot_id",
    "intensity_versions": "snapshot_id,interval_start",
    "generation_versions": "snapshot_id,interval_start,fuel",
    "quality_checks": "capture_id,check_name",
    "v_intensity_latest": "interval_start",
    "v_generation_latest": "interval_start,fuel",
}


def verify_rebuild(config, verification_parent):
    destination = Path(verification_parent) / ("rebuild_" + uuid.uuid4().hex[:10])
    rebuilt = Config(
        root=destination,
        history_days=config.history_days,
        overlap_days=config.overlap_days,
        capacity=config.capacity,
    )
    capture_ids = query(
        config, "SELECT DISTINCT capture_id FROM snapshots ORDER BY capture_id"
    ).capture_id.tolist()
    if not capture_ids:
        raise ValueError("No committed source archives exist")
    paths = [config.root / "bronze" / cid / "manifest.json" for cid in capture_ids]
    for path in paths:
        replay(rebuilt, path)
    checks = {}
    for table, order in TABLE_ORDER.items():
        source = query(config, f"SELECT * FROM {table} ORDER BY {order}")
        copy = query(rebuilt, f"SELECT * FROM {table} ORDER BY {order}")
        pd.testing.assert_frame_equal(source, copy, check_exact=True)
        checks[table] = {
            "rows": len(source),
            "exact_match": True,
            "content_sha256": digest(
                source.to_json(orient="split", date_format="iso", double_precision=15).encode()
            ),
        }
    added = []
    for path in paths:
        result = replay(rebuilt, path)
        added.append(result["intensity_rows"] + result["generation_rows"])
    assert sum(added) == 0, "Replaying the same archives duplicated business rows"
    assert query(rebuilt, "SELECT * FROM checkpoints").empty, (
        "Replay created a live ingestion checkpoint"
    )
    result = {
        "archives": len(paths),
        "tables": checks,
        "second_replay_added_rows": sum(added),
        "live_checkpoints_created": 0,
        "rebuilt_root": str(destination),
    }
    write_json(Path(verification_parent) / "latest_rebuild_check.json", result)
    return result


def safe_restore(archive_path, destination):
    destination = Path(destination).resolve()
    if destination.exists() and any(destination.iterdir()):
        raise ValueError("Restore requires an empty destination; existing work is preserved")
    with zipfile.ZipFile(archive_path) as archive:
        members = archive.infolist()
        if sum(item.file_size for item in members) > 2 * 1024**3:
            raise ValueError("Archive exceeds the 2 GiB restore limit")
        seen = set()
        for item in members:
            name = item.filename
            target = (destination / name).resolve()
            if (
                str(target) in seen
                or "\\" in name
                or ":" in name
                or not target.is_relative_to(destination)
            ):
                raise ValueError("Unsafe or duplicate archive path")
            if (
                Path(name).is_absolute()
                or ".." in Path(name).parts
                or stat.S_ISLNK(item.external_attr >> 16)
            ):
                raise ValueError("Unsafe archive member")
            seen.add(str(target))
        if archive.testzip() is not None:
            raise ValueError("Archive checksum failed")
        destination.mkdir(parents=True, exist_ok=True)
        archive.extractall(destination)
    return destination


def bundled_archives(destination):
    """Read the original real-data ZIP without executing any notebook code."""
    destination = Path(destination)
    if destination.exists():
        return destination
    notebook = Path(__file__).parent / "notebooks/legacy/Carbon_Aware_Compute_Data_Platform.ipynb"
    cells = json.loads(notebook.read_text(encoding="utf-8"))["cells"]
    encoded = None
    for cell in cells:
        source = "".join(cell.get("source", []))
        if cell["cell_type"] != "code" or "BUNDLED_SOURCE_B64 =" not in source:
            continue
        for node in ast.parse(source).body:
            if isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == "BUNDLED_SOURCE_B64"
                for target in node.targets
            ):
                encoded = ast.literal_eval(node.value)
    if encoded is None:
        raise ValueError("The original notebook has no bundled source capture")
    temporary = destination.with_name(destination.name + ".partial")
    if temporary.exists():
        shutil.rmtree(temporary)
    safe_restore(io.BytesIO(base64.b64decode(encoded, validate=True)), temporary)
    temporary.rename(destination)
    return destination
