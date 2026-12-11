# PAVICS Virtual Database

Create a virtual layer of netCDF datasets using NcML aggregation files. These datasets are hosted on THREDDS, which can then serve aggregated datasets. This is useful not only to concatenate files split by time periods, but also combine variables or ensemble realizations. The NcML layer is also useful to add or fix metadata attributes to ensure consistency, compliance with conventions and facilitate search queries.  

## Installation

Install the ECCC datamart tools from the repository root:

```sh
python -m pip install ".[eccc-datamart-sync]"
```

See the [ECCC datamart documentation](ECCC-datamart_sync/README.md) for conversion commands and RDPS CWL usage.
Dependencies and optional extras are defined in [pyproject.toml](pyproject.toml).

## Docker

Build the repository image from the root:

```sh
docker build \
  -f docker/Dockerfile \
  -t pavics-vdb:local \
  .
```

The published image is [pavics/pavics-vdb](https://hub.docker.com/r/pavics/pavics-vdb).
Its default command is `eccc-convert`. Docker build files are in [docker/](docker/).
