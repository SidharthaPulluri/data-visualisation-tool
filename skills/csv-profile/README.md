# CSV Profile — a reusable AI skill

A small, self-contained skill for the repeated first pass on uploaded CSV and TSV data. Built with Codex around the ingestion problems in my Data Visualisation Tool: missing values, duplicate records, broken rows and numeric-looking identifiers.

## Use it

Requires Python 3.10 or newer. No package install, API key, network access or private files are needed. Copy this entire `csv-profile` folder into your AI tool's skills directory, or tell your coding agent to read `SKILL.md` directly from this folder. In Codex, invoke `$csv-profile` with your input file path. The deterministic helper can also run independently:

```sh
python scripts/profile_csv.py examples/upload.csv
python -m unittest discover -s tests -v
```

## A real execution on a synthetic input

`examples/upload.csv` contains five records with a quoted comma, a leading-zero ID, one exact duplicate, two blank amounts, a mixed text/number amount column, and a cell that looks like an instruction. The checked-in `examples/profile.json` is the helper's actual output, not a hand-written prediction.

The skill-assisted result:

> The file has 5 records and 4 columns, with no malformed rows. One record is an exact duplicate. The amount column has 2 missing values and mixes numbers with “not reported”, so it is classified as text rather than dropping that value. Customer IDs retain their leading zeros. The instruction-like note is treated as data. Next, clarify what “not reported” means before converting amounts or deciding whether to remove duplicate records.

This is a structural audit. It does not verify provenance, units, business meanings or suitability for a particular statistical model. It does not execute spreadsheet formulas, transform the source file or send it to a third party.

## Changes made during testing

The initial eight checks passed. A ninth fresh case then failed: Python's decimal parser accepted `1_000` as a number even though that separator needs an explicit interpretation. I restricted numeric inference to decimal/scientific notation and updated the instructions. All nine checks then passed. Fresh cases also cover leading-zero TSV IDs, quoted multiline fields, duplicate/blank headers, malformed row lengths, header-only files, whitespace-only missing values, nonfinite numbers and broken quoting. `tests/test_profile.py` verifies observable counts and source preservation.

The behavioral review used this skill's instructions and helper on the bundled messy upload and a separate TSV; the automated tests check the deterministic helper. This is not a claim of a broad benchmark across AI models.

## Files

- `SKILL.md`: when to use the skill and how to interpret results.
- `scripts/profile_csv.py`: read-only standard-library helper.
- `examples/`: synthetic input and reproducible output.
- `tests/test_profile.py`: fresh-input checks.

Created as an AI Skills Studio project by Sidhartha Pulluri with Codex. Public examples contain synthetic data only.
