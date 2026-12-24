# About this build

This documentation was built on **2026-12-24 02:50 UTC** from commit d719c44 on branch master, for **s3dol 1.0.20** (from pyproject.toml).

#### NOTE
Nothing suggests a mismatch: the tree was clean at the commit above, and the documented version is the one on PyPI.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | d719c44975ecf67b02e444a04ecea7b6ccd6503a |
| Branch              | master                                   |
| Tags at this commit | none                                     |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/s3dol          |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/s3dol                                                                  |
| Run          | 51494743883                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | d719c44975ecf67b02e444a04ecea7b6ccd6503a (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.32  |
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

Latest release: 1.0.20, the same as the documented version.

## Reproduce

```bash
git clone https://github.com/i2mint/s3dol && cd s3dol
git checkout d719c44975ecf67b02e444a04ecea7b6ccd6503a
pip install "epythet==0.2.32"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
