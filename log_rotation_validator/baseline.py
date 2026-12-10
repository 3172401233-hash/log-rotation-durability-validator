from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class NaiveDownstream:
    records: list[bytes] = field(default_factory=list)

    def append(self, line: bytes) -> None:
        self.records.append(line)


class NaivePathOffsetTailer:
    """The failure-shaped tailer: offset is keyed only by path.

    It has no file identity, generation, truncation check, idempotent batch key,
    or durable retry ledger.
    """

    def __init__(self, root: str | Path, downstream: NaiveDownstream) -> None:
        self.root = Path(root)
        self.path = self.root / "app.log"
        self.downstream = downstream
        self.offsets: dict[str, int] = {}
        self.read_calls = 0

    def scan_once(self) -> int:
        self.read_calls += 1
        if not self.path.exists():
            return 0
        key = str(self.path)
        offset = self.offsets.get(key, 0)
        with self.path.open("rb") as handle:
            handle.seek(offset)
            data = handle.read()
            new_offset = handle.tell()
        for line in data.splitlines(keepends=True):
            self.downstream.append(line)
        self.offsets[key] = new_offset
        return len(data)


class BlockingCompressor:
    def compress(self, source_path: str, temporary_path: str, archive_path: str) -> None:
        raise OSError("simulated compression failure: no space left on device")


class NaiveCompressionFirstPipeline:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.downstream = NaiveDownstream()
        self.tailer = NaivePathOffsetTailer(root, self.downstream)
        self.compressor = BlockingCompressor()
        self.blocked = False

    def cycle(self) -> None:
        # The legacy order lets archival failure block the collection loop.
        self.compressor.compress(
            str(self.root / "app.log.1"),
            str(self.root / "app.log.1.gz.tmp"),
            str(self.root / "app.log.1.gz"),
        )
        self.tailer.scan_once()


def run_legacy_canary() -> dict[str, object]:
    import tempfile

    findings: list[dict[str, object]] = []

    with tempfile.TemporaryDirectory(prefix="lrv-legacy-") as tmp:
        root = Path(tmp)
        path = root / "app.log"
        old_lines = [f"log-seq={i:012d} old-offset\n".encode() for i in range(40)]
        path.write_bytes(b"".join(old_lines))
        old_size = path.stat().st_size

        downstream = NaiveDownstream()
        tailer = NaivePathOffsetTailer(root, downstream)
        tailer.scan_once()
        old_checkpoint = tailer.offsets[str(path)]

        path.unlink()
        new_lines = [f"log-seq={1000 + i:012d} reused-inode-name\n".encode() for i in range(120)]
        path.write_bytes(b"".join(new_lines))
        tailer.scan_once()
        received_text = b"".join(downstream.records).decode("utf-8", errors="replace")
        received_new = sum(1 for seq in range(1000, 1120) if f"log-seq={seq:012d}" in received_text)
        findings.append({
            "issue": "path_only_offset_reused_after_file_replacement",
            "old_checkpoint_bytes": old_checkpoint,
            "old_size_bytes": old_size,
            "new_size_bytes": path.stat().st_size,
            "new_records_received": received_new,
            "new_records_missed": 120 - received_new,
            "reproduced": received_new < 120,
        })

    with tempfile.TemporaryDirectory(prefix="lrv-dup-") as tmp:
        root = Path(tmp)
        (root / "app.log").write_bytes(b"".join(f"log-seq={i:012d} duplicate\n".encode() for i in range(10)))
        shared = NaiveDownstream()
        first = NaivePathOffsetTailer(root, shared)
        second = NaivePathOffsetTailer(root, shared)
        first.scan_once()
        second.scan_once()
        findings.append({
            "issue": "multiple_collectors_duplicate_each_batch",
            "records_delivered": len(shared.records),
            "unique_record_markers": len({line.split(b" ")[0] for line in shared.records}),
            "reproduced": len(shared.records) == 20,
        })

    with tempfile.TemporaryDirectory(prefix="lrv-block-") as tmp:
        root = Path(tmp)
        (root / "app.log").write_bytes(b"".join(f"log-seq={i:012d} blocked\n".encode() for i in range(20)))
        pipeline = NaiveCompressionFirstPipeline(root)
        blocked_error = None
        try:
            pipeline.cycle()
        except OSError as exc:
            blocked_error = str(exc)
            pipeline.blocked = True
        findings.append({
            "issue": "compression_failure_blocks_collection",
            "blocked": pipeline.blocked,
            "downstream_records": len(pipeline.downstream.records),
            "error": blocked_error,
            "reproduced": pipeline.blocked and len(pipeline.downstream.records) == 0,
        })

    with tempfile.TemporaryDirectory(prefix="lrv-restart-") as tmp:
        root = Path(tmp)
        (root / "app.log").write_bytes(b"".join(f"log-seq={i:012d} restart\n".encode() for i in range(12)))
        downstream = NaiveDownstream()
        first = NaivePathOffsetTailer(root, downstream)
        first.scan_once()
        second = NaivePathOffsetTailer(root, downstream)
        second.scan_once()
        findings.append({
            "issue": "restart_without_durable_batch_ledger_replays_batch",
            "records_delivered": len(downstream.records),
            "reproduced": len(downstream.records) == 24,
        })

    reproduced_count = sum(1 for finding in findings if finding.get("reproduced"))
    return {
        "name": "naive_baseline_canary",
        "passed": reproduced_count == len(findings),
        "reproduced_count": reproduced_count,
        "expected_findings": len(findings),
        "findings": findings,
    }
