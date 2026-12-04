# Contributing

Create a Python 3.11+ virtual environment. Install the development dependency group (pip 25.1+ with --group dev), then install the checkout with `python -m pip install --no-build-isolation -e .`. Run python -m unittest discover -s tests -v from the repository root. Windows PowerShell and POSIX shells use the same Python commands. Node examples require Node 18 or newer.

For controller changes, include deterministic tests with a virtual clock and local socket tests for behavior that depends on transport state. When changing persistence, demonstrate the last durable phase before and after an interrupted write. Benchmark policy changes against all five baselines and retain raw observations for every seed. Pull requests should describe the changed behavior and the tests actually run.
