# About this build

This documentation was built on **2026-12-22 19:53 UTC** from commit c637339 on branch master, for **s3dol 1.0.19** (from pyproject.toml).

#### WARNING
The documentation and the package may be misaligned:

- The documented version (1.0.19) is behind the latest release on PyPI (1.0.20): `pip install s3dol` gives newer code than these docs describe.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | c6373393c5732d33a2d0cf7791f156fcbaf19b4a |
| Branch              | master                                   |
| Tags at this commit | none                                     |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/s3dol          |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/s3dol                                                                  |
| Run          | 51154083494                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | c6373393c5732d33a2d0cf7791f156fcbaf19b4a (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.26  |
| Sphinx   | 9.1.1   |
| docutils | 0.22.4  |
| Python   | 3.12.16 |

## Configuration as resolved

|               |                           |
|---------------|---------------------------|
| theme         | auto (Sphinx theme furo)  |
| accent        | #006c35                   |
| api_generator | autosummary               |
| ignore        | tests/, scrap/, examples/ |
| agent_outputs | true                      |
| aggregates    | md                        |
| ai_artifacts  | true                      |

## Package on PyPI

Latest release: 1.0.20, newer than the documented version (1.0.19).

## Reproduce

```bash
git clone https://github.com/i2mint/s3dol && cd s3dol
git checkout c6373393c5732d33a2d0cf7791f156fcbaf19b4a
pip install "epythet==0.2.26"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
