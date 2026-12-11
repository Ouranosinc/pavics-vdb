"""Tests for native-grid deterministic RDPS conversion."""

import argparse
import json
import os
import runpy
import shlex
import subprocess
import sys
from datetime import datetime
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import ModuleType
from unittest.mock import Mock

import eccodes
import numpy as np
import pytest
import xarray as xr
from eccc_rdps import FIELDS, MAX_LEAD, Field, convert_rdps, parse_cycle, required_fields, validate_dataset
from ruamel.yaml import YAML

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
    script = Path(__file__).resolve().parents[1] / "ECCC-datamart_sync" / "convert_grib2_to_nc.py"
    namespace = runpy.run_path(str(script), run_name="legacy_import")
    assert "main" in namespace
    assert "rdps_main" not in namespace


@pytest.fixture
def shared_converter() -> ModuleType:
    """
    Load the shared script without starting its scheduled workflow.
    """
    script = Path(__file__).resolve().parents[1] / "ECCC-datamart_sync" / "convert_grib2_to_nc.py"
    spec = spec_from_file_location("shared_converter", script)
    assert spec is not None and spec.loader is not None
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(["arguments"], [([],), (["--product", "geps"],), (["--product=GEPS"],)])
def test_shared_geps_dispatch(
    shared_converter: ModuleType, monkeypatch: pytest.MonkeyPatch, arguments: list[str]
) -> None:
    """
    Tests default and explicit GEPS selection without loading RDPS dependencies.
    """
    run = Mock()
    monkeypatch.setattr(shared_converter, "main", run)
    monkeypatch.setitem(sys.modules, "eccc_rdps", None)
    shared_converter.cli(arguments)
    run.assert_called_once_with()


@pytest.mark.parametrize(["selection"], [(["--product", "rdps"],), (["--product=RDPS"],)])
@pytest.mark.parametrize(["lead"], [(0,), (7,), (MAX_LEAD,)])
def test_shared_rdps_dispatch(
    shared_converter: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, selection: list[str], lead: int
) -> None:
    """
    Tests RDPS-specific argument parsing and conversion dispatch without entering the GEPS workflow.
    """
    geps = Mock()
    convert = Mock()
    monkeypatch.setattr(shared_converter, "main", geps)
    monkeypatch.setattr("eccc_rdps.convert_rdps", convert)
    source, output = tmp_path / "grib", tmp_path / "snapshot.nc"
    shared_converter.cli(
        selection
        + [
            "--input-dir",
            str(source),
            "--output",
            str(output),
            "--cycle",
            "2026120206",
            "--lead",
            str(lead),
        ]
    )
    convert.assert_called_once_with(source, output, parse_cycle("2026120206"), lead)
    geps.assert_not_called()


@pytest.mark.parametrize(["product"], [("geps",), ("rdps",)])
def test_shared_product_help(shared_converter: ModuleType, capsys: pytest.CaptureFixture[str], product: str) -> None:
    """
    Tests that help includes the selector and only the selected product's arguments.
    """
    with pytest.raises(SystemExit) as exc:
        shared_converter.cli(["--product", product, "--help"])
    assert exc.value.code == 0
    help_text = capsys.readouterr().out
    assert "--product" in help_text
    assert ("--input-dir" in help_text) == (product == "rdps")
    assert ("--output" in help_text) == (product == "rdps")


def test_external_launcher_command(shared_converter: ModuleType) -> None:
    """
    Tests that the configured launcher executes the shared CLI from a mounted checkout.
    """
    command = shlex.split(shared_converter.LAUNCH_CONTAINER_COMMAND)
    command[0] = sys.executable
    workdir = Path(shared_converter.__file__).parent / shared_converter.LAUNCH_CONTAINER_RO_WORKDIR
    result = subprocess.run(
        [*command, "--help"], cwd=workdir, check=True, capture_output=True, text=True
    )
    assert "--product" in result.stdout
    assert "--input-dir" not in result.stdout


@pytest.mark.parametrize(
    ["arguments"],
    [
        (["--rdps"],),
        (["--product", "unknown"],),
        (["--product", "geps", "--output", "unexpected.nc"],),
        (["--product", "rdps"],),
    ],
)
def test_shared_invalid_arguments_do_not_start_work(
    shared_converter: ModuleType, monkeypatch: pytest.MonkeyPatch, arguments: list[str]
) -> None:
    """
    Tests rejection of unsupported selectors and mismatched product arguments before processing starts.
    """
    geps, rdps = Mock(), Mock()
    monkeypatch.setattr(shared_converter, "main", geps)
    monkeypatch.setattr("eccc_rdps.convert_rdps", rdps)
    with pytest.raises(SystemExit) as exc:
        shared_converter.cli(arguments)
    assert exc.value.code == 2
    geps.assert_not_called()
    rdps.assert_not_called()


def test_shared_product_registration(shared_converter: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Tests extension through handler registration without changing dispatcher branches.
    """
    received = []

    def handler(parser: argparse.ArgumentParser, argv: list[str]) -> None:
        parser.add_argument("--example", required=True)
        received.append(parser.parse_args(argv).example)

    monkeypatch.setitem(shared_converter.PRODUCT_HANDLERS, "extra", handler)
    shared_converter.cli(["--product", "extra", "--example", "selected"])
    assert received == ["selected"]


def test_installed_geps_configuration(
    shared_converter: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """
    Tests resolution of packaged GEPS defaults when no configuration is beside the installed module.
    """
    configuration = tmp_path / "installed" / "convert_grib2_to_nc.conf"
    configuration.parent.mkdir()
    configuration.write_text('CONVERT_GRIB2_TO_NC_INPATH_DEFAULT = "/data/grib"\n')
    entry = Mock()
    entry.name = configuration.name
    entry.locate.return_value = configuration
    monkeypatch.setattr(shared_converter, "__file__", str(tmp_path / "convert_grib2_to_nc.py"))
    monkeypatch.setattr(shared_converter, "distribution_files", Mock(return_value=[entry]))
    assert shared_converter._configuration_path() == configuration


@pytest.mark.parametrize(["entry_count"], [(None,), (0,), (1,), (2,)])
def test_missing_installed_geps_configuration(
    shared_converter: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, entry_count: int | None
) -> None:
    """
    Tests explicit failure for missing, ambiguous or unavailable installed GEPS configuration files.
    """
    entry = Mock()
    entry.name = "convert_grib2_to_nc.conf"
    entry.locate.return_value = tmp_path / "installed" / entry.name
    entries = None if entry_count is None else [entry] * entry_count
    monkeypatch.setattr(shared_converter, "__file__", str(tmp_path / "convert_grib2_to_nc.py"))
    monkeypatch.setattr(shared_converter, "distribution_files", Mock(return_value=entries))
    with pytest.raises(FileNotFoundError):
        shared_converter._configuration_path()


@pytest.mark.parametrize(["lead"], [("-1",), (str(MAX_LEAD + 1),), ("bad",)])
def test_shared_invalid_rdps_lead(shared_converter: ModuleType, monkeypatch: pytest.MonkeyPatch, lead: str) -> None:
    """
    Tests rejection of out-of-range and non-integer RDPS leads before conversion starts.
    """
    convert = Mock()
    monkeypatch.setattr("eccc_rdps.convert_rdps", convert)
    with pytest.raises(SystemExit) as exc:
        shared_converter.cli(
            [
                "--product",
                "rdps",
                "--input-dir",
                "grib",
                "--output",
                "snapshot.nc",
                "--cycle",
                "2026120206",
                "--lead",
                lead,
            ]
        )
    assert exc.value.code == 2
    convert.assert_not_called()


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
            if field.height is not None:
                assert data.attrs["source_height_above_ground_m"] == field.height
        assert "level" not in ds and "a" not in ds and "b" not in ds
        assert ds.PR.attrs["accumulation_start"] == cycle.isoformat()


@pytest.mark.parametrize(["lead"], [(0,), (MAX_LEAD,)])
def test_cwl_selected_snapshot_output(tmp_path: Path, lead: int) -> None:
    """
    Tests that CWL converts the selected snapshot and collects its cycle-and-lead filename.

    Use the published image when ``ECCC_TEST_IMAGE`` is set, or the installed converter locally.
    """
    cycle = parse_cycle("2026120206")
    source = tmp_path / "grib"
    source.mkdir()
    for field in required_fields(lead):
        write_grib(source, field, cycle, lead)
    tool = Path(__file__).resolve().parents[1] / "ECCC-datamart_sync" / "convert-rdps.cwl"
    document = YAML(typ="safe").load(tool.read_text())
    image = os.environ.get("ECCC_TEST_IMAGE")
    if image:
        document["requirements"]["DockerRequirement"]["dockerPull"] = image
    else:
        document["hints"] = {"DockerRequirement": document["requirements"].pop("DockerRequirement")}
    local_tool = tmp_path / "convert-rdps.cwl"
    local_tool.write_text(json.dumps(document))
    output_dir = tmp_path / "output"
    result = subprocess.run(
        [
            str(Path(sys.executable).with_name("cwltool")),
            *([] if image else ["--no-container"]),
            "--outdir",
            str(output_dir),
            str(local_tool),
            "--input_dir",
            str(source),
            "--cycle",
            "2026120206",
            "--lead",
            str(lead),
        ],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
        env={**os.environ, "PATH": f"{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}"},
    )
    expected = f"2026120206_{lead:03d}.nc"
    assert json.loads(result.stdout)["netcdf"]["basename"] == expected
    with xr.open_dataset(output_dir / expected, decode_timedelta=False) as ds:
        validate_dataset(ds, cycle, lead)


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


@pytest.mark.parametrize(["value"], [("2026120203",), ("not-a-date",), ("202612026",), ("20261202060",)])
def test_invalid_cycle(value: str) -> None:
    """
    Tests rejection of non-cycle and malformed initialization values.
    """
    with pytest.raises(ValueError):
        parse_cycle(value)
