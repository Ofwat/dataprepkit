# Excel validation

Use `dataprepkit.validation` to check Excel workbooks before loading them into
a data pipeline. Define reusable checks in Python, JSON, or YAML.

- Check required sheets, column headers, table boundaries, expected cell
  values, formulas, and workbook features.
- Check for missing values, duplicates, invalid values, and incorrect data
  types.
- Compare a workbook with a reference workbook or check values against a
  database using SQLAlchemy.

Results include errors, warnings, and checks that could not run, with sheet
and cell locations where available.

## Quick start

From the repository root, install DataPrepKit in your Python environment.

```bash
python -m pip install -e .
```

Run the single-file profile against the bundled example workbook.

```python
from dataprepkit.validation import load_validation_config, validate_excel

config = load_validation_config("profiles/single_file.yaml")
result = validate_excel("examples/validation_fixtures/candidate.xlsx", config=config)
print(result.format_report())
```

## Configure your own checks

Save the following as `validation.yaml` in the repository root. It requires a
`Data` sheet with `ID` and `Status` headers in the first row and at least one
usable data row. IDs must be present and unique. Populated status values must
be `Active` or `Inactive`.

```yaml
tables:
  - name: example_data
    required: true
    sheet_selector:
      mode: exact
      value: Data
    header_row: 1
    header_policy:
      required_columns:
        - ID
        - Status
    column_definitions:
      - name: ID
      - name: Status
    data_boundary:
      mode: last_non_empty_row
      columns:
        - ID
        - Status
    data_presence: require_one_usable_row
    column_validations:
      - column: ID
        required: true
        unique: true
      - column: Status
        allowed_values:
          - Active
          - Inactive
```

Load these rules over the standalone profile to inherit its default settings.
Replace `data/example.xlsx` with the path to your workbook.

```python
from dataprepkit.validation import load_validation_config, validate_excel

config = load_validation_config(
    "validation.yaml",
    compatibility_profile="profiles/standalone.yaml",
)
result = validate_excel("data/example.xlsx", config=config)
print(result.format_report())
```

## Read the results

`validate_excel()` returns a `ValidationResult`. The `is_valid` flag means
the result contains no errors. Check `complete` for run completion and
`not_run` for individual checks that could not run. Use `errors` and
`warnings` to inspect individual findings.

```python
from dataprepkit.validation import validation_result_to_dataframe

if result.is_valid and result.complete:
    print("Validation passed")

results_dict = result.to_dict()
results_df = validation_result_to_dataframe(result)
```

## Starter profiles

| Profile | Use it to |
| --- | --- |
| [`single_file.yaml`](../../profiles/single_file.yaml) | Check formula errors and workbook features. |
| [`standalone.yaml`](../../profiles/standalone.yaml) | Add your own checks for a single workbook. |
| [`reference.yaml`](../../profiles/reference.yaml) | Compare a workbook with a reference workbook. |

## API reference

| Function | Purpose |
| --- | --- |
| `validate_excel()` | Run the configured checks on an Excel workbook. |
| `load_validation_config()` | Load configuration from a Python dictionary, JSON, or YAML. |
| `validate_config()` | Validate a configuration against the expected schema. |
| `validation_result_to_dataframe()` | Convert a result to a pandas DataFrame. |
| `list_profiles()` | List starter profiles in a directory. |
| `list_available_rules()` | List built-in validation rules. |
| `register_rule()` | Register a custom rule. |

See the [Excel validation guide](../../EXCEL_VALIDATION.md) for workbook
comparison, database lookups, custom rules, and reporting options.
