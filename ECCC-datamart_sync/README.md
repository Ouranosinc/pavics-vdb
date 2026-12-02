# ECCC datamart conversion

The existing no-argument `convert_grib2_to_nc.py` GEPS workflow is unchanged. The new deterministic RDPS path
converts one initialization and lead into one NetCDF, with no ensemble-member filter or regridding.

## Installation and invocation

From this directory, in the intended environment:

```sh
python -m pip install .
eccc-rdps-convert --input-dir /data/grib --output /data/2026120212_001.nc --cycle 2026120212 --lead 1
```

The original script also accepts `--rdps` followed by the same arguments. Without `--rdps`, it follows its
original GEPS path and configuration.

The input directory must contain the selected ECCC `RLatLon0.09` GRIB2 files for that initialization and lead.
`eccc_rdps.required_fields()` and `Field.filename()` resolve the required inputs. Downloading, retries, retention
and historical stitching belong to the separate RDPS manager, not this converter.

## Data contract

Outputs use `time`, `reftime`, `leadtime`, native `rlat`/`rlon`, two-dimensional `lat`/`lon`, and CF
`rotated_pole` metadata. Initialization is UTC at 00, 06, 12 or 18. Leads are hourly from 0 through 84.
Source GRIB forecast identity, grids, heights, pressure levels and units are checked before atomic publication.

| Output | Source | Output units |
| --- | --- | --- |
| `TT_model_levels` | Air temperature at 2 m, approved proxy | `deg_C` |
| `UU_model_levels`, `VV_model_levels` | Grid-relative wind components at 10 m, approved proxies | `kts` |
| `TD` | Dew point at 2 m | `deg_C` |
| `PN` | Mean sea-level pressure | `mb` |
| `PR`, `PC` | Total and convective precipitation accumulated since initialization | `m` |
| `TT_pressure_levels` | Air temperature at 850 hPa | `deg_C` |
| `UU_pressure_levels`, `VV_pressure_levels` | Wind components at 850 hPa | `kts` |
| `GZ` | Geopotential height at 500 and 850 hPa | `dam` |
| `HU` | Specific humidity at 700 and 850 hPa | `1` |

These are the parent fields for the Resoterre UNet's fourteen channels. The shared `pres` axis contains
500, 700 and 850 hPa. Unrequested combinations are missing values, not additional downloaded channels.
Select the pressure levels listed above. `HU` is specific humidity, not relative humidity. `PN` is mean
sea-level pressure, not surface pressure.

The approved height proxies retain `source_height_above_ground_m` and are three-dimensional fields with axes
`time`, `rlat`, `rlon`. They do not invent the reference sample's hybrid `level`, `a`, `b`, or `pref` metadata.
The source grid is preserved even if its dimensions differ from older reference data. Regional selection,
wind rotation, spatial interpolation, normalization and model inference are outside this converter.

`PR` and `PC` remain cycle-cumulative, not precipitation rates. At T+00 they are zero by definition. ECCC does
not publish their GRIB files at that lead. The ECCC total-precipitation parameter can decode with `unknown`
units in ecCodes. Its centre and GRIB identifiers are checked explicitly before conversion from water-equivalent
kg per square metre to metres.

## Container and CWL

```sh
docker build -t eccc-rdps-converter:local .
docker run --rm -v /data:/data eccc-rdps-converter:local \
  eccc-rdps-convert --input-dir /data/grib --output /data/2026120212_001.nc --cycle 2026120212 --lead 1
cwltool convert-rdps.cwl --input_dir /data/grib --cycle 2026120212 --lead 1
```

The CWL tool stages a directory of downloaded GRIB files and returns `rdps.nc`. It references
`ghcr.io/ouranosinc/pavics-vdb-eccc-datamart-sync:latest`. This remote image becomes available only after the
new workflow is merged and run with GHCR package permissions.

The image workflow builds and runs converter tests for relevant pull requests. Pushes to `master` publish
the full commit-hash tag and update `latest`. Manual runs publish the commit tag and update `latest` only
when run against `master`. Pull requests do not publish images.

On rootless Docker installations whose user namespace cannot map the host UID, use CWL's `--no-match-user`
option. The container then uses the rootless runtime's default mapped user. For rootful Docker, add
`--user "$(id -u):$(id -g)"` to direct `docker run` commands to avoid root-owned output files.
