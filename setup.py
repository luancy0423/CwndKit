from pathlib import Path
from setuptools import setup

root = Path(".")
items = [*root.glob("*.md"), Path("LICENSE"), Path("requirements-dev.txt")]
for directory in ("docs", "examples", "skills", "benchmarks"):
    items.extend(
        p
        for p in Path(directory).rglob("*")
        if p.is_file() and "__pycache__" not in p.parts
    )
groups = {}
for item in items:
    groups.setdefault(str(Path("share/cwndkit") / item.parent), []).append(str(item))
setup(data_files=sorted(groups.items()))
