# ECCC datamart conversion

Tools for converting ECCC datamart GRIB2 data to NetCDF.

- `eccc-convert` selects the GEPS or RDPS workflow with `--product`.

## Installation and Invocation

From the repository root, in the intended environment:

```sh
python -m pip install ".[eccc-datamart-sync]"
```

`eccc-convert` is the conversion entry point for local execution, Docker and CWL.
Its `--product` option selects the workflow:

```sh
eccc-convert \
  --product geps

eccc-convert \
  --product rdps \
  --input-dir /data/grib \
  --output /data/2026120212_001.nc \
  --cycle 2026120212 \
  --lead 1
```

GEPS runs a download and ensemble batch workflow configured through `convert_grib2_to_nc.conf` and environment
variables. It is also the default when `--product` is omitted. RDPS converts a local snapshot.
Display the selected product's arguments and constraints:

```sh
eccc-convert \
  --product rdps \
  --help
```

`convert_grib2_to_nc.cli()` dispatches products through `PRODUCT_HANDLERS`.
`eccc_rdps` defines the RDPS arguments and conversion API.
The valid time is the cycle plus the lead.

The input directory must contain the selected ECCC `RLatLon0.09` GRIB2 files for that initialization and lead.
Each GRIB2 file supplies a variable or pressure level. `--output` names the single NetCDF combining those
fields for the chosen `--cycle` and `--lead`.
`eccc_rdps.required_fields()` and `Field.filename()` resolve the required inputs. RDPS conversion reads local
files.

## Data contract

Outputs use `time`, `reftime`, `leadtime`, native `rlat`/`rlon`, two-dimensional `lat`/`lon`, and CF
`rotated_pole` metadata.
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
Select the pressure levels listed above. `HU` is specific humidity. `PN` is mean sea-level pressure.

The `*_model_levels` names are aliases for the fixed-height fields listed above.
These fields retain `source_height_above_ground_m` and have axes `time`, `rlat`, `rlon`.

`PR` and `PC` are cycle-cumulative. At T+00 they are initialized to zero.
The ECCC total-precipitation parameter can decode with `unknown`
units in ecCodes. Its centre and GRIB identifiers are checked explicitly before conversion from water-equivalent
kg per square metre to metres.

## Container and CWL

Install the optional CWL runner on the host:

```sh
python -m pip install ".[eccc-datamart-sync,cwl]"
```

Docker must be installed separately and running for container execution.
Node.js must be available on the host for CWL's filename expression.

```sh
docker build \
  -f docker/Dockerfile \
  -t pavics-vdb:local \
  .

docker run \
  --rm \
  -v /data:/data \
  pavics-vdb:local \
  eccc-convert \
  --product rdps \
  --input-dir /data/grib \
  --output /data/2026120212_001.nc \
  --cycle 2026120212 \
  --lead 1

cwltool ECCC-datamart_sync/convert-rdps.cwl \
  --input_dir /data/grib \
  --cycle 2026120212 \
  --lead 1
```

The CWL tool invokes `eccc-convert` with `--product rdps`,
passing the input directory, cycle and lead.
It returns a file named `YYYYMMDDHH_LLL.nc`,
using the selected cycle and a three-digit lead.
The example produces `2026120212_001.nc`.
Its input documentation describes the same cycle and lead restrictions as the CLI.
The container image is `docker.io/pavics/pavics-vdb:0.2.0`.

The `docker-build-test.yml` workflow runs converter tests and lint checks,
then builds the repository image.
Pushes to `master` update the rolling `latest` image.
Release Git tag pushes publish an image using the semantic version without the `v` prefix.
Manual runs publish the corresponding image when selecting `master` or a Git tag.
Pull requests and manual runs on other branches build images locally in the workflow.
Publishing authenticates to Docker Hub with the repository secrets `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN`.
The token requires write access to the `pavics/pavics-vdb` Docker Hub repository.

Published images are pulled and exercised through CWL in the publishing workflow.
Anonymous pulls require a public
[Docker Hub repository](https://hub.docker.com/r/pavics/pavics-vdb).
Private images require a Docker Hub login with read access before running CWL.

The image runs as the regular `pavics` user with UID/GID `1000:1000`.
Mounted output directories must be writable by that user.
For other host IDs on rootful Docker, add `--user "$(id -u):$(id -g)"` to direct `docker run` commands.

On rootless Docker installations whose user namespace cannot map the host UID, use CWL's `--no-match-user`
option. The container then uses the image's default user.
Mounted directories must grant access to its host-mapped UID/GID.
