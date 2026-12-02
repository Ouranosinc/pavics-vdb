"""Tests for native-grid deterministic RDPS conversion."""

from datetime import datetime
from pathlib import Path
import runpy
import sys

import eccodes
import numpy as np
import pytest
import xarray as xr

from eccc_rdps import FIELDS, Field, convert_rdps, parse_cycle, required_fields, validate_dataset

PARAMETERS = {
    "TT_model_levels": 167,
    "UU_model_levels": 165,
    "VV_model_levels": 166,
    "TD": 168,
    "PN": 151,
    "PR": 228,
    "PC": 143,
    "TT_pressure_levels": 130,
    "GZ": 156,
    "HU": 133,
    "UU_pressure_levels": 131,
    "VV_pressure_levels": 132,
}


def test_legacy_geps_import_does_not_require_rdps(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Tests that the no-argument GEPS path still imports without the new RDPS module or its dependencies.
    """
    monkeypatch.setattr(sys, "argv", ["convert_grib2_to_nc.py"])
    monkeypatch.setitem(sys.modules, "eccc_rdps", None)
    script = Path(__file__).resolve().parents[1] / "convert_grib2_to_nc.py"
    namespace = runpy.run_path(str(script), run_name="legacy_import")
    assert "main" in namespace
    assert "rdps_main" not in namespace


def write_grib(directory: Path, field: Field, cycle: datetime, lead: int) -> Path:
    """
    Create a small real GRIB message with the required source geometry.
    """
    message = eccodes.codes_grib_new_from_samples("rotated_ll_sfc_grib2")
    try:
        for key, value in {
            "Ni": 3,
            "Nj": 2,
            "latitudeOfFirstGridPointInDegrees": -1,
            "latitudeOfLastGridPointInDegrees": 0,
            "longitudeOfFirstGridPointInDegrees": 0,
            "longitudeOfLastGridPointInDegrees": 2,
            "iDirectionIncrementInDegrees": 1,
            "jDirectionIncrementInDegrees": 1,
            "jScansPositively": 1,
            "dataDate": int(cycle.strftime("%Y%m%d")),
            "dataTime": cycle.hour * 100,
            "paramId": PARAMETERS[field.name],
        }.items():
            eccodes.codes_set(message, key, value)
        if field.name in ("PR", "PC"):
            for key, value in {
                "centre": "cwao",
                "discipline": 0,
                "parameterCategory": 1,
                "parameterNumber": 8 if field.name == "PR" else 10,
            }.items():
                eccodes.codes_set(message, key, value)
        if field.pressure is not None:
            eccodes.codes_set(message, "typeOfLevel", "isobaricInhPa")
            eccodes.codes_set(message, "level", field.pressure)
        elif field.height is not None:
            eccodes.codes_set(message, "typeOfLevel", "heightAboveGround")
            eccodes.codes_set(message, "level", field.height)
        if field.name in ("PR", "PC"):
            eccodes.codes_set(message, "stepType", "accum")
            eccodes.codes_set(message, "startStep", 0)
        eccodes.codes_set(message, "endStep", lead)
        eccodes.codes_set_values(message, np.full(6, 280.0))
        path = directory / field.filename(cycle, lead)
        with path.open("wb") as stream:
            eccodes.codes_write(message, stream)
        return path
    finally:
        eccodes.codes_release(message)


@pytest.mark.parametrize(["lead"], [(0,), (1,)])
def test_convert_deterministic_snapshot(tmp_path: Path, lead: int) -> None:
    """
    Tests reference channel coverage, native coordinates, units and approved heights with real GRIB inputs.
    """
    cycle = parse_cycle("2026120206")
    for field in required_fields(lead):
        write_grib(tmp_path, field, cycle, lead)
    output = tmp_path / "converted.nc"
    convert_rdps(tmp_path, output, cycle, lead)
    with xr.open_dataset(output, decode_timedelta=False) as ds:
        validate_dataset(ds, cycle, lead)
        np.testing.assert_array_equal(ds.rlat, [-1, 0])
        np.testing.assert_array_equal(ds.rlon, [0, 1, 2])
        for field in FIELDS:
            data = ds[field.name]
            if field.pressure is not None:
                data = data.sel(pres=field.pressure)
            expected = 0 if lead == 0 and field.name in ("PR", "PC") else 280 * field.scale + field.offset
            np.testing.assert_allclose(data, expected, rtol=1e-5)
        assert ds.TT_model_levels.attrs["source_height_above_ground_m"] == 2
        assert ds.UU_model_levels.attrs["source_height_above_ground_m"] == 10
        assert "level" not in ds and "a" not in ds and "b" not in ds
        assert ds.PR.attrs["accumulation_start"] == cycle.isoformat()


def test_bad_identity_does_not_replace_output(tmp_path: Path) -> None:
    """
    Tests that a wrong initialization cannot publish a misleading forecast or replace an existing output.
    """
    cycle = parse_cycle("2026120206")
    wrong = parse_cycle("2026120200")
    field = required_fields(1)[0]
    source = write_grib(tmp_path, field, wrong, 1)
    source.rename(tmp_path / field.filename(cycle, 1))
    output = tmp_path / "converted.nc"
    output.write_bytes(b"previous output")
    with pytest.raises(ValueError, match="forecast identity"):
        convert_rdps(tmp_path, output, cycle, 1)
    assert output.read_bytes() == b"previous output"


@pytest.mark.parametrize(["value"], [("2026120203",), ("not-a-date",)])
def test_invalid_cycle(value: str) -> None:
    """
    Tests rejection of non-cycle and malformed initialization values.
    """
    with pytest.raises(ValueError):
        parse_cycle(value)
