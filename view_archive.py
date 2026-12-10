"""Read the extracted tables and both Gold versions without restoring absolute paths."""

import argparse
import json
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO


class ArchiveFileIO(PyArrowFileIO):
    def new_input(self, location):
        uri = urlsplit(location)
        if uri.scheme not in ("file", ""):
            raise ValueError(f"Unexpected URI in local archive: {location}")
        original = Path(unquote(uri.path))
        relative = original.relative_to(Path(self.properties["archive.original_root"]))
        relocated = Path(self.properties["archive.local_root"]) / relative
        return super().new_input(relocated.as_uri())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive_dir", type=Path, help="Extracted directory containing catalog.sqlite")
    args = parser.parse_args()
    root = args.archive_dir.resolve()
    original = (root / "original_root.txt").read_text(encoding="utf-8").strip()
    catalog = SqlCatalog(
        "lake", uri=f"sqlite:///{root / 'catalog.sqlite'}", **{
            "py-io-impl": "view_archive.ArchiveFileIO",
            "archive.original_root": original,
            "archive.local_root": str(root),
        },
    )
    for name in ("bronze.vacancies", "silver.analyst", "gold.skill_stacks"):
        table = catalog.load_table(name)
        print(f"{name}: {sum(task.file.record_count for task in table.scan().plan_files())} rows")

    gold = catalog.load_table("gold.skill_stacks")
    for label, snapshot in (("hw3", gold.snapshot_by_name("hw3")), ("main", gold.current_snapshot())):
        example = gold.scan(
            snapshot_id=snapshot.snapshot_id,
            row_filter="median_net_rub IS NOT NULL",
            limit=3,
        ).to_arrow().to_pylist()
        print(label, snapshot.snapshot_id, json.dumps(example, ensure_ascii=False))
    print("history", gold.inspect.history().to_pylist())


if __name__ == "__main__":
    main()
