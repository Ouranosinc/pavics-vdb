# Releases

Prepare releases from a clean checkout of `master`.
Install the development tools from the repository root:

```sh
python -m pip install ".[dev]"
```

Preview a version bump:

```sh
bump-my-version bump \
  --dry-run \
  minor
```

Apply the bump, choosing `major`, `minor` or `patch`:

```sh
bump-my-version bump minor
```

The configuration reads the current version from `project.version` in `pyproject.toml`.
It updates the package version, Docker version label and release image references in CWL and documentation,
then commits the changes and creates an annotated `v<version>` Git tag.

Push the release commit and its tag:

```sh
git push \
  --follow-tags \
  origin \
  master
```

CI publishes `latest` from `master`.
Release Git tags retain the `v` prefix.
Docker image tags use the semantic version without that prefix.
Versioned image references use this format:

```sh
docker pull docker.io/pavics/pavics-vdb:0.1.0
```

Dataset-specific conversion and CWL instructions are in the
[ECCC datamart documentation](../ECCC-datamart_sync/README.md).
