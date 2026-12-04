# Release v0.1.0

The distribution includes the SDK, CLI and typed package. Source archives carry tests, docs, skills, examples and measured benchmarks. Wheels install supplementary files beneath the environment's share/cwndkit directory. Build from the release checkout using Python 3.11+ and the pinned development environment:

```sh
python -m pip install -r requirements-dev.txt
python setup.py sdist bdist_wheel
python -m unittest discover -s tests -v
python examples/recovery.py
python examples/processes.py --node
```

Install the wheel into a clean virtual environment, change to a directory outside the checkout and run cwndkit demo. To verify an sdist, install dist/cwndkit-0.1.0.tar.gz into another clean environment. Confirm GitHub Actions passes on Windows and Linux. Inspect the archive contents and checksums before upload.

## GitHub handoff

From the CwndKit repository, with GitHub CLI logged into the intended account:

```sh
gh auth status
gh repo create CwndKit --public --source=. --remote=origin --push
git push origin v0.1.0
gh release create v0.1.0 dist/cwndkit-0.1.0-py3-none-any.whl dist/cwndkit-0.1.0.tar.gz dist/SHA256SUMS --verify-tag --title "CwndKit v0.1.0" --notes-file CHANGELOG.md
```

If the repository already exists, verify git remote get-url origin and push main and the local v0.1.0 tag to that repository. If the release already exists, inspect its assets with gh release view v0.1.0. Retain the original artifact hashes when resuming.

## Package index

The first package-index publication requires separately authorized publisher credentials. Check the exact artifacts, then use:

```sh
python -m pip install twine
python -m twine check dist/cwndkit-0.1.0.tar.gz dist/cwndkit-0.1.0-py3-none-any.whl
python -m twine upload dist/cwndkit-0.1.0.tar.gz dist/cwndkit-0.1.0-py3-none-any.whl
```

Name lookup is point-in-time. A missing public project page does not reserve a package name or establish trademark rights.
