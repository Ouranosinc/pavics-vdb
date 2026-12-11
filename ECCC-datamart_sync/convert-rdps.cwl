cwlVersion: v1.2
class: CommandLineTool
label: Convert a downloaded RDPS snapshot on its native grid
doc: >-
  Convert one RDPS initialization and forecast lead with eccc-convert --product rdps.
  The valid time is the UTC initialization plus the lead in hours.
  The CLI checks the cycle format and lead range before conversion.
  The output is YYYYMMDDHH_LLL.nc, with the selected cycle and a three-digit lead.
requirements:
  InlineJavascriptRequirement: {}
  DockerRequirement:
    dockerPull: docker.io/ouranosinc/pavics-vdb-eccc-datamart-sync:latest
  ResourceRequirement:
    coresMin: 1
    ramMin: 1536
baseCommand: [eccc-convert]
inputs:
  input_dir:
    type: Directory
    doc: >-
      Directory containing the required per-variable ECCC RLatLon0.09 GRIB2 files
      for the selected cycle and lead. This tool does not download input files.
    inputBinding:
      prefix: --input-dir
  cycle:
    type: string
    doc: >-
      UTC forecast initialization as exactly ten digits YYYYMMDDHH.
      The calendar date must be valid and HH must be 00, 06, 12 or 18.
      For example, 2026120206 selects the 2026-12-02 06:00 UTC initialization.
    inputBinding:
      prefix: --cycle
  lead:
    type: int
    doc: >-
      Integer forecast hours after the initialization, from 0 through 84 inclusive.
      A lead of 0 selects the initialization time and 84 selects 3.5 days later.
    inputBinding:
      prefix: --lead
arguments:
  - --product
  - rdps
  - prefix: --output
    valueFrom: &snapshot_name $(inputs.cycle + "_" + ("000" + inputs.lead).slice(-3) + ".nc")
outputs:
  netcdf:
    type: File
    outputBinding:
      glob: *snapshot_name
