# ECCC datamart conversion

Tools for converting ECCC datamart GRIB2 data to NetCDF. `convert_grib2_to_nc.py` runs the GEPS workflow.
`eccc-rdps-convert` converts one deterministic RDPS initialization and lead into one NetCDF on its native grid.

## Installation and invocation

From this directory, in the intended environment:

```sh
python -m pip install .
eccc-rdps-convert --input-dir /data/grib --output /data/2026120212_001.nc --cycle 2026120212 --lead 1
```

`python convert_grib2_to_nc.py --rdps` accepts the same RDPS arguments. Invoking
`python convert_grib2_to_nc.py` without arguments runs the GEPS workflow, configured through
`convert_grib2_to_nc.conf` and environment variables.

The input directory must contain the selected ECCC `RLatLon0.09` GRIB2 files for that initialization and lead.
`eccc_rdps.required_fields()` and `Field.filename()` resolve the required inputs. RDPS conversion reads local
files. Downloading, retries, retention and historical stitching are outside the RDPS command's scope.

## Data contract

Outputs use `time`, `reftime`, `leadtime`, native `rlat`/`rlon`, two-dimensional `lat`/`lon`, and CF
`rotated_pole` metadata. Initialization is UTC at 00, 06, 12 or 18. Leads are hourly from 0 through 84.
Source GRIB forecast identity, grids, heights, pressure levels and units are checked before atomic publication.

| Output | Source | Output units |
| --- | --- | --- |
| `TT_model_levels` | Air temperature at 2 m | `deg_C` |
| `UU_model_levels`, `VV_model_levels` | Grid-relative wind components at 10 m | `kts` |
| `TD` | Dew point at 2 m | `deg_C` |
| `PN` | Mean sea-level pressure | `mb` |
| `PR`, `PC` | Total and convective precipitation accumulated since initialization | `m` |
| `TT_pressure_levels` | Air temperature at 850 hPa | `deg_C` |
| `UU_pressure_levels`, `VV_pressure_levels` | Wind components at 850 hPa | `kts` |
| `GZ` | Geopotential height at 500 and 850 hPa | `dam` |
| `HU` | Specific humidity at 700 and 850 hPa | `1` |

The shared `pres` axis contains 500, 700 and 850 hPa. Unrequested variable/pressure combinations are missing values.
Select the pressure levels listed above. `HU` is specific humidity, not relative humidity. `PN` is mean
sea-level pressure, not surface pressure.

The `*_model_levels` names are aliases for the fixed-height fields listed above, not native hybrid model levels.
These fields retain `source_height_above_ground_m` and have axes `time`, `rlat`, `rlon`. Hybrid coordinates and
coefficients are not generated. Regional selection, wind rotation, spatial interpolation, normalization and
model inference are outside the RDPS converter's scope.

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
`ghcr.io/ouranosinc/pavics-vdb-eccc-datamart-sync:latest`.

The image workflow builds and runs converter tests for relevant pull requests. Pushes to `master` publish
the full commit-hash tag and update `latest`. Manual runs publish the commit tag and update `latest` only
when run against `master`. Pull requests do not publish images.
Publishing requires GHCR package write permissions.

On rootless Docker installations whose user namespace cannot map the host UID, use CWL's `--no-match-user`
option. The container then uses the rootless runtime's default mapped user. For rootful Docker, add
`--user "$(id -u):$(id -g)"` to direct `docker run` commands to avoid root-owned output files.
