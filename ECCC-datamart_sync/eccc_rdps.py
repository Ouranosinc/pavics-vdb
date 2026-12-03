"""Convert one deterministic RDPS valid time without regridding."""

import argparse
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
import os
import tempfile

import eccodes
import numpy as np
import xarray as xr

UTC = timezone.utc


@dataclass(frozen=True)
class Field:
    """Describe a source field and its reference-compatible output."""

    product: str
    name: str
    units: str
    scale: float = 1.0
    offset: float = 0.0
    pressure: int | None = None
    height: int | None = None

    def filename(self, cycle: datetime, lead: int) -> str:
        """
        Resolve the dated ECCC rotated-grid filename.
        """
        return f"{cycle:%Y%m%dT%HZ}_MSC_RDPS_{self.product}_RLatLon0.09_PT{lead:03d}H.grib2"


FIELDS = (
    Field("AirTemp_AGL-2m", "TT_model_levels", "deg_C", offset=-273.15, height=2),
    Field("WindU_AGL-10m", "UU_model_levels", "kts", scale=1 / 0.5144444444444445, height=10),
    Field("WindV_AGL-10m", "VV_model_levels", "kts", scale=1 / 0.5144444444444445, height=10),
    Field("DewPoint_AGL-2m", "TD", "deg_C", offset=-273.15, height=2),
    Field("Pressure_MSL", "PN", "mb", scale=0.01),
    Field("Precip-Accum_Sfc", "PR", "m", scale=0.001),
    Field("ConvectivePrecip-Accum_Sfc", "PC", "m", scale=0.001),
    Field("AirTemp_IsbL-0850", "TT_pressure_levels", "deg_C", offset=-273.15, pressure=850),
    Field("GeopotentialHeight_IsbL-0500", "GZ", "dam", scale=0.1, pressure=500),
    Field("GeopotentialHeight_IsbL-0850", "GZ", "dam", scale=0.1, pressure=850),
    Field("SpecificHumidity_IsbL-0700", "HU", "1", pressure=700),
    Field("SpecificHumidity_IsbL-0850", "HU", "1", pressure=850),
    Field("WindU_IsbL-0850", "UU_pressure_levels", "kts", scale=1 / 0.5144444444444445, pressure=850),
    Field("WindV_IsbL-0850", "VV_pressure_levels", "kts", scale=1 / 0.5144444444444445, pressure=850),
)

# 'Field.units' is the NetCDF output unit after source * scale + offset.
# This separate mapping validates accepted GRIB input-unit labels by 'Field.name'.
# Fields at different pressure levels share validation when their output name matches.
SOURCE_UNITS = {
    "TT_model_levels": {"K"},
    "TT_pressure_levels": {"K"},
    "TD": {"K"},
    "UU_model_levels": {"m s**-1"},
    "VV_model_levels": {"m s**-1"},
    "UU_pressure_levels": {"m s**-1"},
    "VV_pressure_levels": {"m s**-1"},
    "PN": {"Pa"},
    "PR": {"kg m**-2", "mm", "unknown"},
    "PC": {"kg m**-2", "mm"},
    "HU": {"kg kg**-1"},
    "GZ": {"gpm"},
}


def required_fields(lead: int) -> tuple[Field, ...]:
    """
    Exclude unpublished precipitation accumulations at initialization.
    """
    if not 0 <= lead <= 84:
        raise ValueError("RDPS lead must be between 0 and 84 hours")
    return tuple(field for field in FIELDS if lead != 0 or field.name not in ("PR", "PC"))


def parse_cycle(value: str) -> datetime:
    """
    Parse a UTC cycle initialization.
    """
    cycle = datetime.strptime(value, "%Y%m%d%H").replace(tzinfo=UTC)
    if cycle.hour % 6:
        raise ValueError("RDPS initialization must be 00, 06, 12 or 18 UTC")
    return cycle


def geometry(path: Path) -> tuple[np.ndarray, np.ndarray, dict[str, float | str]]:
    """
    Recover native rotated coordinates and CF pole metadata from GRIB.
    """
    with path.open("rb") as stream:
        message = eccodes.codes_grib_new_from_file(stream)
        if message is None:
            raise ValueError(f"No GRIB message in {path}")
        try:
            get = partial(eccodes.codes_get, message)
            if get("gridType") != "rotated_ll" or get("jPointsAreConsecutive"):
                raise ValueError("Only row-major native RDPS rotated latitude/longitude is supported")
            ni, nj = int(get("Ni")), int(get("Nj"))
            lon0 = (float(get("longitudeOfFirstGridPointInDegrees")) + 180) % 360 - 180
            lat0 = float(get("latitudeOfFirstGridPointInDegrees"))
            dx = float(get("iDirectionIncrementInDegrees")) * (-1 if get("iScansNegatively") else 1)
            dy = float(get("jDirectionIncrementInDegrees")) * (1 if get("jScansPositively") else -1)
            pole = {
                "grid_mapping_name": "rotated_latitude_longitude",
                "grid_north_pole_latitude": -float(get("latitudeOfSouthernPoleInDegrees")),
                "grid_north_pole_longitude": (float(get("longitudeOfSouthernPoleInDegrees")) % 360) - 180,
                "north_pole_grid_longitude": float(get("angleOfRotationInDegrees")),
                "earth_radius": float(get("radius")),
            }
            return lat0 + np.arange(nj) * dy, lon0 + np.arange(ni) * dx, pole
        finally:
            eccodes.codes_release(message)


def atomic_netcdf(dataset: xr.Dataset, output: Path) -> None:
    """
    Publish a complete NetCDF on the destination filesystem.
    """
    output.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{output.name}.", suffix=".nc", dir=output.parent)
    os.close(fd)
    try:
        encoding = {name: {"zlib": True, "complevel": 1} for name in dataset.data_vars if dataset[name].ndim >= 2}
        dataset.to_netcdf(temporary, engine="netcdf4", encoding=encoding)
        os.replace(temporary, output)
    finally:
        Path(temporary).unlink(missing_ok=True)


def validate_dataset(dataset: xr.Dataset, cycle: datetime, lead: int) -> None:
    """
    Check model channel coverage and forecast identity without loading grids.
    """
    required = {field.name for field in FIELDS}
    missing = required - set(dataset.data_vars)
    if missing:
        raise ValueError(f"Missing RDPS variables: {sorted(missing)}")
    for name in ("time", "rlat", "rlon", "lat", "lon", "pres", "reftime", "leadtime", "rotated_pole"):
        if name not in dataset:
            raise ValueError(f"Missing RDPS coordinate: {name}")
    expected_time = np.datetime64((cycle + timedelta(hours=lead)).replace(tzinfo=None), "ns")
    if dataset.sizes.get("time") != 1 or dataset.time.values[0] != expected_time:
        raise ValueError("Incorrect RDPS valid time")
    if dataset.reftime.values != np.datetime64(cycle.replace(tzinfo=None), "ns"):
        raise ValueError("Incorrect RDPS initialization")
    if float(dataset.leadtime.values[0]) != lead:
        raise ValueError("Incorrect RDPS lead")
    for field in FIELDS:
        data = dataset[field.name]
        if data.attrs.get("units") != field.units or not {"time", "rlat", "rlon"}.issubset(data.dims):
            raise ValueError(f"Incorrect units or dimensions for {field.name}")
        if field.pressure is not None and field.pressure not in dataset.pres:
            raise ValueError(f"Missing pressure level {field.pressure}")


def convert_rdps(input_dir: Path, output: Path, cycle: datetime, lead: int) -> None:
    """
    Merge selected GRIB fields into one reference-compatible NetCDF snapshot.

    Approved fixed-height proxies retain their source heights. Precipitation remains
    cycle-cumulative. The native grid is neither cropped nor interpolated.
    """
    fields = required_fields(lead)
    with ExitStack() as stack:
        arrays: dict[str, list[xr.DataArray]] = {}
        rlat, rlon, pole = geometry(input_dir / fields[0].filename(cycle, lead))
        coordinates: dict[str, xr.DataArray] = {}
        for field in fields:
            path = input_dir / field.filename(cycle, lead)
            source = stack.enter_context(
                xr.open_dataset(
                    path,
                    engine="cfgrib",
                    backend_kwargs={
                        "indexpath": "",
                        "read_keys": ["discipline", "parameterCategory", "parameterNumber"],
                    },
                )
            )
            if len(source.data_vars) != 1:
                raise ValueError(f"Expected a single GRIB field in {path}")
            data = next(iter(source.data_vars.values()))
            if data.dims != ("y", "x") or data.shape != (len(rlat), len(rlon)):
                raise ValueError(f"Unexpected RDPS field shape in {path}")
            expected_time = np.datetime64(cycle.replace(tzinfo=None), "ns")
            if source.time.values != expected_time or source.step.values != np.timedelta64(lead, "h"):
                raise ValueError(f"Unexpected forecast identity in {path}")
            if field.pressure is not None and float(source.isobaricInhPa) != field.pressure:
                raise ValueError(f"Unexpected pressure in {path}")
            if field.height is not None and float(source.heightAboveGround) != field.height:
                raise ValueError(f"Unexpected height in {path}")
            units = data.attrs.get("units")
            if units not in SOURCE_UNITS[field.name]:
                raise ValueError(f"Unexpected source units {units!r} in {path}")
            if units == "unknown" and (
                source.attrs.get("GRIB_centre") != "cwao"
                or data.attrs.get("GRIB_discipline") != 0
                or data.attrs.get("GRIB_parameterCategory") != 1
                or data.attrs.get("GRIB_parameterNumber") != 8
            ):
                raise ValueError(f"Unrecognized ECCC total precipitation parameter in {path}")
            if coordinates:
                for src, dst in (("latitude", "lat"), ("longitude", "lon")):
                    if not np.array_equal(source[src].values, coordinates[dst].values):
                        raise ValueError(f"Inconsistent source grids in {path}")
            else:
                coordinates = {
                    dst: xr.DataArray(source[src].values, dims=("rlat", "rlon"), attrs=source[src].attrs)
                    for src, dst in (("latitude", "lat"), ("longitude", "lon"))
                }
            attrs = dict(data.attrs)
            attrs.update(
                units=field.units, grid_mapping="rotated_pole", source_product=field.product, source_units=units
            )
            if field.height is not None:
                attrs["source_height_above_ground_m"] = field.height
            if field.name.endswith("_model_levels"):
                attrs["comment"] = "Approved fixed-height proxy, not a native hybrid model-level field."
            if field.name in ("PR", "PC"):
                if data.attrs.get("GRIB_stepType") != "accum":
                    raise ValueError(f"Expected cycle accumulation in {path}")
                with path.open("rb") as stream:
                    message = eccodes.codes_grib_new_from_file(stream)
                    try:
                        if eccodes.codes_get(message, "startStep") != 0:
                            raise ValueError(f"Precipitation is not accumulated from initialization in {path}")
                    finally:
                        eccodes.codes_release(message)
                attrs["cell_methods"] = "time: sum"
                attrs["accumulation_start"] = cycle.isoformat()
            array = xr.DataArray(
                data.data * field.scale + field.offset, dims=("rlat", "rlon"), attrs=attrs, name=field.name
            )
            if field.pressure is not None:
                array = array.expand_dims(pres=[field.pressure])
            arrays.setdefault(field.name, []).append(array)
        variables = {
            name: xr.concat(values, dim="pres") if len(values) > 1 else values[0] for name, values in arrays.items()
        }
        if lead == 0:
            for name in ("PR", "PC"):
                variables[name] = xr.zeros_like(variables["PN"])
                variables[name].attrs = {
                    "units": "m",
                    "grid_mapping": "rotated_pole",
                    "cell_methods": "time: sum",
                    "accumulation_start": cycle.isoformat(),
                    "comment": "Cycle accumulation is zero by definition at initialization. Not published as GRIB.",
                }
        ds = xr.Dataset(variables, coords=coordinates).assign_coords(rlat=rlat, rlon=rlon)
        ds = ds.expand_dims(time=[(cycle + timedelta(hours=lead)).replace(tzinfo=None)])
        ds["reftime"] = xr.DataArray(np.datetime64(cycle.replace(tzinfo=None), "ns"))
        ds["leadtime"] = xr.DataArray([float(lead)], dims="time", attrs={"units": "hours"})
        ds["rotated_pole"] = xr.DataArray(0, attrs=pole)
        ds.rlat.attrs = {"standard_name": "grid_latitude", "units": "degrees", "axis": "Y"}
        ds.rlon.attrs = {"standard_name": "grid_longitude", "units": "degrees", "axis": "X"}
        ds.pres.attrs = {"standard_name": "air_pressure", "units": "hPa", "positive": "down"}
        ds.time.attrs = {"standard_name": "time", "long_name": "Validity time", "axis": "T"}
        ds.attrs = {
            "Conventions": "CF-1.8",
            "source": "ECCC RDPS native RLatLon0.09 GRIB2",
            "product": "forecast",
            "proxy_policy": "TT_model_levels: 2 m temperature. UU/VV_model_levels: 10 m grid-relative winds.",
        }
        validate_dataset(ds, cycle, lead)
        atomic_netcdf(ds, output)


def add_arguments(parser: argparse.ArgumentParser) -> None:
    """
    Define arguments for one RDPS initialization and lead.
    """
    parser.add_argument(
        "--input-dir",
        required=True,
        type=Path,
        help="Directory of per-variable GRIB2 files for the selected cycle and lead",
    )
    parser.add_argument(
        "--output",
        required=True,
        type=Path,
        help="Destination NetCDF file combining the selected cycle/lead's variables",
    )
    parser.add_argument("--cycle", required=True, type=parse_cycle, help="YYYYMMDDHH in UTC")
    parser.add_argument("--lead", required=True, type=int, help="Forecast hours after initialization (0 to 84)")


def main(argv: list[str] | None = None) -> None:
    """
    Convert a downloaded RDPS snapshot from the command line.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    add_arguments(parser)
    args = parser.parse_args(argv)
    convert_rdps(args.input_dir, args.output, args.cycle, args.lead)


if __name__ == "__main__":
    main()
