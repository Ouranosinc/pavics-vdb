# PAVICS Virtual Database

Create a virtual layer of netCDF datasets using NcML aggregation files. These datasets are hosted on THREDDS,
which can then serve aggregated datasets. This is useful not only to concatenate files split by time periods,
but also combine variables or ensemble realizations. The NcML layer is also useful to add or fix metadata
attributes to ensure consistency, compliance with conventions and facilitate search queries.

## Dataset tools

- [ECCC datamart](ECCC-datamart_sync/README.md): installation, conversion, Docker and RDPS CWL usage.

## Releases

See the [release instructions](docker/README.md).

## License

Licensed under the [Apache License 2.0](LICENSE).
