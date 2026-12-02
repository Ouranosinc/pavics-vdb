cwlVersion: v1.2
class: CommandLineTool
label: Convert a downloaded RDPS snapshot on its native grid
requirements:
  DockerRequirement:
    dockerPull: ghcr.io/ouranosinc/pavics-vdb-eccc-datamart-sync:latest
  ResourceRequirement:
    coresMin: 1
    ramMin: 1536
baseCommand: [eccc-rdps-convert]
inputs:
  input_dir:
    type: Directory
    inputBinding:
      prefix: --input-dir
  cycle:
    type: string
    doc: UTC initialization as YYYYMMDDHH at 00, 06, 12 or 18 UTC
    inputBinding:
      prefix: --cycle
  lead:
    type: int
    inputBinding:
      prefix: --lead
arguments: [--output, rdps.nc]
outputs:
  netcdf:
    type: File
    outputBinding:
      glob: rdps.nc
