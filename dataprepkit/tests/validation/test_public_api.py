from datetime import datetime
from pathlib import Path
import shutil
from zipfile import ZIP_DEFLATED, ZipFile

import openpyxl
import pytest
from sqlalchemy import create_engine, event, text
from openpyxl.styles import Color, PatternFill
from openpyxl.worksheet.table import Table
from openpyxl.worksheet.formula import ArrayFormula
from openpyxl.chart import BarChart, Reference
from openpyxl.workbook.defined_name import DefinedName


from dataprepkit.validation import (
    ComparisonConfig,
    ConfigurationError,
    CellComparison,
    CellLocation,
    ColumnDefinition,
    ColumnValidation,
    ColumnSelector,
    DataBoundary,
    EmptyRowRule,
    ExpectedCellCheck,
    HeaderPolicy,
    DataFrameLoadPolicy,
    CrossTableCheck,
    DatabaseCheck,
    DatabaseDimension,
    DatabaseLookup,
    DiagnosticEvent,
    LookupColumnValidation,
    ReportingPolicy,
    RuntimePolicy,
    WorkbookFeaturePolicy,
    SheetPolicy,
    SheetSelector,
    TableConfig,
    TableValidation,
    ValidationEvent,
    ValidationResult,
    validation_result_to_dataframe,
    WorkbookValidationConfig,
    WorkbookCheck,
    dump_validation_config,
    dump_validation_result,
    get_config_schema,
    list_profiles,
    list_available_rules,
    list_registered_rules,
    register_rule,
    unregister_rule,
    load_validation_config,
    load_validation_result,
    validate_config,
    validate_excel,
)


def make_config(
    required_sheet="Data",
    workbook_checks=None,
    extra_sheet_action="ignore",
    ignored_selectors=None,
):
    configured_checks = list(workbook_checks or [])
    if extra_sheet_action != "ignore":
        configured_checks.insert(
            0,
            WorkbookCheck(
                rule_code="extra_sheet",
                enabled=True,
                scope="all_sheets",
                severity=extra_sheet_action,
            ),
        )
    return WorkbookValidationConfig(
        config_version="1",
        comparison=ComparisonConfig(
            case_sensitive=False,
            accent_sensitive=True,
            trim_whitespace=True,
            collapse_internal_whitespace=False,
            empty_string_is_null=True,
            null_tokens=[],
            collation_name="test-collation",
        ),
        sheet_policy=SheetPolicy(
            required_selectors=[
                SheetSelector(mode="exact", value=required_sheet)
            ],
            ignored_selectors=ignored_selectors or [],
            selector_match_action="all",
        ),
        tables=[],
        expected_cells=[],
        workbook_checks=configured_checks,
        enabled_rules=None,
        rule_severity={},
        runtime=RuntimePolicy(
            max_cells_scanned=1000,
            read_only=False,
            macro_policy="reject",
            missing_formula_cache_action="not_run",
        ),
        compatibility=None,
    )


def make_database_type_config():
    return make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Cd", "Measure_Value"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "Measure_Cd"},
                    value_columns=["Expected_Value_Type"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="measure_value_type",
                    rule_code="measure_value_type",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column_validations=[
                        {
                            "column": "Measure_Value",
                            "value_type_from": "Expected_Value_Type",
                        }
                    ],
                )
            ],
        }
    )


def write_workbook(path: Path, sheet_name: str):
    workbook = openpyxl.Workbook()
    workbook.active.title = sheet_name
    workbook.save(path)


def write_workbook_with_sheets(path: Path, sheet_names):
    workbook = openpyxl.Workbook()
    workbook.active.title = sheet_names[0]
    for sheet_name in sheet_names[1:]:
        workbook.create_sheet(sheet_name)
    workbook.save(path)


def test_public_validation_exports_are_available():
    assert WorkbookValidationConfig
    assert validate_config
    assert validate_excel


def test_database_validation_configuration_is_typed_and_reusable():
    lookup = DatabaseLookup(
        name="measure_dimension",
        schema="Dimensions",
        table="dim_measure",
        key_columns={"Measure_Cd": "Measure_Cd"},
        value_columns=["Expected_Value_Type"],
    )
    check = DatabaseCheck(
        name="measure_value_type",
        rule_code="measure_value_type",
        source_table="process_data",
        lookup="measure_dimension",
        column_validations=[
            {
                "column": "Measure_Value",
                "value_type_from": "Expected_Value_Type",
            }
        ],
    )

    config = make_config().model_copy(
        update={
            "tables": [TableConfig(name="process_data")],
            "database_lookups": [lookup],
            "database_checks": [check],
        }
    )

    assert config.database_lookups[0].name == "measure_dimension"
    assert config.database_checks[0].source_table == "process_data"
    assert validate_config(config.model_dump(mode="json")) == config


@pytest.mark.parametrize("identifier", ["dim-measure", "select", "a" * 129])
def test_database_lookup_rejects_unsafe_identifiers(identifier):
    with pytest.raises(ValueError, match="identifier"):
        DatabaseLookup(
            name="measure_dimension",
            table=identifier,
            key_columns={"Measure_Cd": "Measure_Cd"},
            value_columns=["Expected_Value_Type"],
        )


def test_database_check_requires_engine_and_marks_result_incomplete(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN001", 125])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Cd", "Measure_Value"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "Measure_Cd"},
                    value_columns=["Expected_Value_Type"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="measure_value_type",
                    rule_code="measure_value_type",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column_validations=[
                        {
                            "column": "Measure_Value",
                            "value_type_from": "Expected_Value_Type",
                        }
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config)

    assert result.complete is False
    assert [(event.rule_code, event.description) for event in result.not_run] == [
        (
            "measure_value_type",
            "Database check 'measure_value_type' requires a SQLAlchemy engine",
        )
    ]


def test_validate_excel_requires_engine_as_keyword_only_argument(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.save(candidate_path)

    with pytest.raises(TypeError, match="positional"):
        validate_excel(
            candidate_path,
            make_config(),
            None,
            None,
            None,
            None,
            None,
            object(),
        )


def test_database_check_uses_lookup_to_validate_loaded_excel_values(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN001", "TBC"])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_measure VALUES (:code, :value_type)"
            ),
            {"code": "INN001", "value_type": "numeric"},
        )
    statements = []
    event.listen(
        engine,
        "before_cursor_execute",
        lambda _connection, _cursor, statement, *_args: statements.append(
            statement
        ),
    )

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Cd", "Measure_Value"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "Measure_Cd"},
                    value_columns=["Expected_Value_Type"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="measure_value_type",
                    rule_code="measure_value_type",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column_validations=[
                        {
                            "column": "Measure_Value",
                            "value_type_from": "Expected_Value_Type",
                        }
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("measure_value_type", "B2"),
    ]
    assert result.errors[0].metadata["lookup_name"] == "measure_dimension"
    assert result.errors[0].metadata["source_key"] == {"Measure_Cd": "INN001"}
    assert result.errors[0].metadata["column"] == "Measure_Value"
    assert result.errors[0].metadata["dimension_values"] == {
        "Expected_Value_Type": "numeric",
    }
    assert (
        "Measure_Cd='INN001'" in result.errors[0].description
    )
    assert "Expected_Value_Type='numeric'" in result.errors[0].description
    assert any(
        statement.lstrip().upper().startswith("SELECT")
        for statement in statements
    )
    assert all(
        not statement.lstrip().upper().startswith(
            ("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP")
        )
        for statement in statements
    )


def test_database_checks_reuse_lookup_results(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(
        ["Measure_Cd", "Measure_Value", "Other_Value"]
    )
    workbook.active.append(["INN001", "TBC", "also text"])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_measure VALUES ('INN001', 'numeric')"
            )
        )
    statements = []
    event.listen(
        engine,
        "before_cursor_execute",
        lambda _connection, _cursor, statement, *_args: statements.append(
            statement
        ),
    )

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=[
                            "Measure_Cd",
                            "Measure_Value",
                            "Other_Value",
                        ],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "Measure_Cd"},
                    value_columns=["Expected_Value_Type"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="measure_value_type",
                    rule_code="measure_value_type",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column_validations=[
                        {
                            "column": "Measure_Value",
                            "value_type_from": "Expected_Value_Type",
                        }
                    ],
                ),
                DatabaseCheck(
                    name="other_value_type",
                    rule_code="other_value_type",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column_validations=[
                        {
                            "column": "Other_Value",
                            "value_type_from": "Expected_Value_Type",
                        }
                    ],
                ),
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert {event.rule_code for event in result.errors} == {
        "measure_value_type",
        "other_value_type",
    }
    lookup_selects = [
        statement
        for statement in statements
        if "FROM \"dim_measure\"" in statement
    ]
    assert len(lookup_selects) == 1


def test_dimension_value_check_reports_missing_database_dimension_value(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Business_Type_Cd"])
    workbook.active.append(["AddCtrl"])
    workbook.active.append(["ADDN2"])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_business_type "
                "(Business_Type_Cd TEXT, Business_Type_Id INTEGER)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_business_type VALUES "
                "('AddCtrl', 1)"
            )
        )

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Business_Type_Cd"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="business_type_dimension",
                    table="dim_business_type",
                    key_columns={
                        "Business_Type_Cd": "Business_Type_Cd",
                    },
                    value_columns=["Business_Type_Id"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="business_type_exists",
                    rule_code="dimension_value",
                    source_table="process_data",
                    lookup="business_type_dimension",
                    column="Business_Type_Cd",
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("dimension_value", "A3"),
    ]
    assert result.errors[0].actual_value == "ADDN2"
    assert result.errors[0].metadata["lookup_name"] == (
        "business_type_dimension"
    )
    assert result.errors[0].description == (
        "Value 'ADDN2' in Excel column 'Business_Type_Cd' on sheet 'Data' was not "
        "found in column 'Business_Type_Cd' of dimension table 'dim_business_type' "
        "(lookup 'business_type_dimension'). Check the value for a typo in Excel. "
        "If the value is correct, verify that it exists in the dimension table."
    )


def test_dimension_value_check_explains_blank_and_unmatched_legacy_codes(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Legacy_Measure_Cd"])
    workbook.active.append([None])
    workbook.active.append(["NA"])
    workbook.active.append(["A14025ADJ"])
    workbook.active.append(["   "])
    workbook.active.append(["AddCtrl"])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_legacy_measure "
                "(Legacy_Boncode TEXT, Legacy_Measure_Id INTEGER)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_legacy_measure VALUES "
                "('AddCtrl', 1)"
            )
        )

    base_config = make_config()
    base_config = base_config.model_copy(
        update={
            "comparison": base_config.comparison.model_copy(
                update={"null_tokens": ["NA"]}
            )
        }
    )
    config = base_config.model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Legacy_Measure_Cd"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="legacy_boncode_dimension",
                    schema="main",
                    table="dim_legacy_measure",
                    key_columns={
                        "Legacy_Measure_Cd": "Legacy_Boncode",
                    },
                    value_columns=["Legacy_Measure_Id"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="legacy_measure_exists",
                    rule_code="dimension_value",
                    source_table="process_data",
                    lookup="legacy_boncode_dimension",
                    column="Legacy_Measure_Cd",
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert [
        (event.rule_code, event.cell_reference)
        for event in result.errors
    ] == [
        ("dimension_value", "A2"),
        ("dimension_value", "A3"),
        ("dimension_value", "A4"),
        ("dimension_value", "A5"),
    ]
    assert result.errors[0].description == (
        "Excel column 'Legacy_Measure_Cd' on sheet 'Data' is blank. Enter a value "
        "from column 'Legacy_Boncode' of dimension table 'main.dim_legacy_measure' "
        "(lookup 'legacy_boncode_dimension'). If this field is optional for this "
        "row, review whether the validation check should apply."
    )
    assert "Value 'NA' in Excel column" in result.errors[1].description
    assert result.errors[2].description == (
        "Value 'A14025ADJ' in Excel column 'Legacy_Measure_Cd' on sheet 'Data' "
        "was not found in column 'Legacy_Boncode' of dimension table "
        "'main.dim_legacy_measure' "
        "(lookup 'legacy_boncode_dimension'). Check the value for a typo in Excel. "
        "If the value is correct, verify that it exists in the dimension table."
    )

    assert result.errors[3].description == result.errors[0].description
    assert {event.sheet_name for event in result.errors} == {"Data"}


def test_empty_formula_does_not_extend_last_non_empty_table_boundary(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd"])
    workbook.active.append(["INN001"])
    workbook.active["A10"] = '=""'
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Measure_Id INTEGER)"
            )
        )
        connection.execute(
            text("INSERT INTO dim_measure VALUES ('INN001', 1)")
        )

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Cd"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "Measure_Cd"},
                    value_columns=["Measure_Id"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="measure_exists",
                    rule_code="dimension_value",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column="Measure_Cd",
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert not result.errors
    assert not result.not_run


def test_database_check_can_report_a_warning_severity(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN001", "TBC"])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_measure VALUES ('INN001', 'numeric')"
            )
        )

    base_config = make_database_type_config()
    config = base_config.model_copy(
        update={
            "database_checks": [
                base_config.database_checks[0].model_copy(
                    update={"severity": "warning"}
                )
            ]
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert not result.errors
    assert [event.rule_code for event in result.warnings] == [
        "measure_value_type"
    ]
    assert result.is_valid is True


def test_database_check_respects_enabled_rules(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN001", "TBC"])
    workbook.save(candidate_path)

    base_config = make_database_type_config()
    config = base_config.model_copy(update={"enabled_rules": []})

    result = validate_excel(candidate_path, config)

    assert result.complete is True
    assert (
        "measure_value_type",
        "Database check is disabled by configuration",
    ) in [
        (event.rule_code, event.description) for event in result.not_run
    ]


def test_database_check_dependency_is_not_run_after_failed_prerequisite(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN001", "TBC"])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_measure VALUES ('INN001', 'numeric')"
            )
        )

    base_config = make_database_type_config()
    first_check = base_config.database_checks[0].model_copy(
        update={"name": "base_type_check"}
    )
    dependent_check = base_config.database_checks[0].model_copy(
        update={
            "name": "dependent_check",
            "depends_on": ["base_type_check"],
        }
    )
    config = base_config.model_copy(
        update={"database_checks": [first_check, dependent_check]}
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert [event.rule_code for event in result.errors] == [
        "measure_value_type"
    ]
    assert result.not_run[0].rule_code == "measure_value_type"
    assert result.not_run[0].description == (
        "Database check 'dependent_check' depends on a check that did not pass"
    )


def test_database_check_dependency_runs_after_passing_prerequisite(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(
        ["Measure_Cd", "Measure_Value", "Other_Value"]
    )
    workbook.active.append(["INN001", 125, "TBC"])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_measure VALUES ('INN001', 'numeric')"
            )
        )

    base_config = make_database_type_config()
    table = base_config.tables[0].model_copy(
        update={
            "data_boundary": base_config.tables[0].data_boundary.model_copy(
                update={
                    "columns": [
                        "Measure_Cd",
                        "Measure_Value",
                        "Other_Value",
                    ]
                }
            )
        }
    )
    first_check = base_config.database_checks[0].model_copy(
        update={"name": "base_type_check"}
    )
    dependent_check = base_config.database_checks[0].model_copy(
        update={
            "name": "dependent_check",
            "depends_on": ["base_type_check"],
            "column_validations": [
                LookupColumnValidation(
                    column="Other_Value",
                    value_type_from="Expected_Value_Type",
                )
            ],
        }
    )
    config = base_config.model_copy(
        update={
            "tables": [table],
            "database_checks": [first_check, dependent_check],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert [event.rule_code for event in result.errors] == [
        "measure_value_type"
    ]
    assert not result.not_run
    assert result.errors[0].cell_reference == "C2"


def test_database_check_rejects_unknown_dependency():
    data = make_database_type_config().model_dump()
    data["database_checks"][0]["depends_on"] = ["missing_check"]

    with pytest.raises(ConfigurationError, match="not configured"):
        validate_config(data)


def test_database_check_rejects_dependency_cycle():
    data = make_database_type_config().model_dump()
    first = data["database_checks"][0]
    second = dict(first)
    first["name"] = "first_check"
    first["depends_on"] = ["second_check"]
    second["name"] = "second_check"
    second["depends_on"] = ["first_check"]
    data["database_checks"] = [first, second]

    with pytest.raises(ConfigurationError, match="cycles"):
        validate_config(data)


def test_database_lookup_duplicate_names_report_names_and_indexes():
    data = make_database_type_config().model_dump()
    data["database_lookups"].append(data["database_lookups"][0].copy())

    with pytest.raises(
        ConfigurationError,
        match=r"duplicate names.*measure_dimension.*\[0, 1\]",
    ):
        validate_config(data)


def test_database_duplicate_check_uses_mapped_dimension_columns(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Organisation_Cd", "Measure_Value"])
    workbook.active.append(["INN001", "AFW", 100])
    workbook.active.append(["INN001", "AFW", 125])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(measure_code TEXT, measure_id INTEGER)"
            )
        )
        connection.execute(
            text(
                "CREATE TABLE dim_organisation "
                "(org_code TEXT, organisation_id INTEGER)"
            )
        )
        connection.execute(
            text("INSERT INTO dim_measure VALUES ('INN001', 1)")
        )
        connection.execute(
            text("INSERT INTO dim_organisation VALUES ('AFW', 2)")
        )

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=[
                            "Measure_Cd",
                            "Organisation_Cd",
                            "Measure_Value",
                        ],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "measure_code"},
                    value_columns=["measure_id"],
                ),
                DatabaseLookup(
                    name="organisation_dimension",
                    table="dim_organisation",
                    key_columns={"Organisation_Cd": "org_code"},
                    value_columns=["organisation_id"],
                ),
            ],
            "database_checks": [
                DatabaseCheck(
                    name="conflicting_measure_records",
                    rule_code="conflicting_duplicate",
                    source_table="process_data",
                    dimensions=[
                        DatabaseDimension(
                            source_column="Measure_Cd",
                            lookup="measure_dimension",
                            canonical_column="measure_id",
                        ),
                        DatabaseDimension(
                            source_column="Organisation_Cd",
                            lookup="organisation_dimension",
                            canonical_column="organisation_id",
                        ),
                    ],
                    value_columns=["Measure_Value"],
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert [event.rule_code for event in result.errors] == [
        "conflicting_duplicate"
    ]


def test_database_check_reports_source_key_missing_from_lookup(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN002", 125])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_measure VALUES ('INN001', 'numeric')"
            )
        )

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Cd", "Measure_Value"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "Measure_Cd"},
                    value_columns=["Expected_Value_Type"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="measure_value_type",
                    rule_code="measure_value_type",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column_validations=[
                        {
                            "column": "Measure_Value",
                            "value_type_from": "Expected_Value_Type",
                        }
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert [event.rule_code for event in result.errors] == [
        "database_missing_lookup"
    ]
    assert "was not found in lookup" in result.errors[0].description
    assert result.errors[0].cell_reference == "A2"


def test_database_check_does_not_accept_conflicting_lookup_rows(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN001", 125])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_measure VALUES "
                "('INN001', 'numeric'), ('INN001', 'text')"
            )
        )

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Cd", "Measure_Value"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "Measure_Cd"},
                    value_columns=["Expected_Value_Type"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="measure_value_type",
                    rule_code="measure_value_type",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column_validations=[
                        {
                            "column": "Measure_Value",
                            "value_type_from": "Expected_Value_Type",
                        }
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert result.complete is False
    assert len(result.not_run) == 1
    assert result.not_run[0].description.endswith("returned conflicting rows")


def test_database_lookup_filters_scd2_rows_before_duplicate_detection(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN001", "TBC"])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT, Current_Ind INTEGER)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO dim_measure VALUES "
                "('INN001', 'numeric', 0), "
                "('INN001', 'text', 0), "
                "('INN001', 'numeric', 1)"
            )
        )

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Cd", "Measure_Value"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "Measure_Cd"},
                    value_columns=["Expected_Value_Type"],
                    filters={"Current_Ind": 1},
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="measure_value_type",
                    rule_code="measure_value_type",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column_validations=[
                        {
                            "column": "Measure_Value",
                            "value_type_from": "Expected_Value_Type",
                        }
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("measure_value_type", "B2"),
    ]
    assert not result.not_run


def test_database_value_type_allows_null_values_when_configured(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN001", None])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT)"
            )
        )
        connection.execute(
            text("INSERT INTO dim_measure VALUES ('INN001', 'numeric')")
        )

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="process_data",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Cd", "Measure_Value"],
                    ),
                )
            ],
            "database_lookups": [
                DatabaseLookup(
                    name="measure_dimension",
                    table="dim_measure",
                    key_columns={"Measure_Cd": "Measure_Cd"},
                    value_columns=["Expected_Value_Type"],
                )
            ],
            "database_checks": [
                DatabaseCheck(
                    name="measure_value_type",
                    rule_code="measure_value_type",
                    source_table="process_data",
                    lookup="measure_dimension",
                    column_validations=[
                        {
                            "column": "Measure_Value",
                            "value_type_from": "Expected_Value_Type",
                            "null_policy": "allow",
                        }
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config, engine=engine)

    assert result.is_valid
    assert not result.errors
    assert not result.not_run


@pytest.mark.parametrize("source_column", ["Enhancement_Cd", "Enhancement_Code"])
def test_dimension_value_reports_missing_source_key_column(tmp_path, source_column):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value", "Enhancement_Code"])
    workbook.active.append(["INN001", 125, "E1"])
    workbook.save(candidate_path)

    config = make_database_type_config().model_copy(
        update={
            "database_lookups": [
                DatabaseLookup(
                    name="additional_enhancement_dimension",
                    table="dim_enhancement",
                    key_columns={source_column: "enhancement_code"},
                    value_columns=["enhancement_id"],
                ),
            ],
            "database_checks": [
                DatabaseCheck(
                    name="enhancement_exists",
                    rule_code="dimension_value",
                    source_table="process_data",
                    lookup="additional_enhancement_dimension",
                    column=source_column,
                ),
            ],
        }
    )
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE dim_enhancement "
            "(enhancement_code TEXT, enhancement_id INTEGER)"
        ))
        connection.execute(text("INSERT INTO dim_enhancement VALUES ('E1', 1)"))

    result = validate_excel(candidate_path, config, engine=engine)

    if source_column == "Enhancement_Code":
        assert result.complete is True
        assert result.is_valid is True
        assert result.not_run == []
        assert result.processed_counts["dimension_value"] == 1
        return

    assert result.complete is False
    frame = validation_result_to_dataframe(result)
    details = frame.loc[frame["event_type"].eq("not_run")]
    assert details["check"].tolist() == ["DIMENSION_VALUE"]
    assert details["sheet_name"].tolist() == ["Data"]
    assert details["cell_reference"].isna().all()
    assert details["description"].tolist() == [
        "Lookup 'additional_enhancement_dimension' did not run because the Excel "
        "column 'Enhancement_Cd' is missing from source table 'process_data' on "
        "sheet 'Data'. Restore the missing header in Excel. If the workbook uses "
        "an approved alternative heading, update the lookup's Excel-side key_columns "
        "and the database check settings in the validation profile to match."
    ]


def test_database_value_type_reports_null_dimension_keys(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append([None, 125])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE dim_measure "
                "(Measure_Cd TEXT, Expected_Value_Type TEXT)"
            )
        )

    result = validate_excel(
        candidate_path,
        make_database_type_config(),
        engine=engine,
    )

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("database_missing_lookup", "A2"),
    ]


@pytest.mark.parametrize(
    ("schema_name", "setup_sql", "expected_description"),
    [
        (
            None,
            None,
            "Lookup 'measure_dimension' could not find 'dim_measure' in the connected "
            "database. Check the lookup's schema and table in the validation profile.",
        ),
        (
            "main",
            None,
            "Lookup 'measure_dimension' could not find 'main.dim_measure' in the "
            "connected database. Check the lookup's schema and table in the "
            "validation profile.",
        ),
        (
            None,
            "CREATE TABLE dim_measure (Measure_Cd TEXT)",
            "Lookup 'measure_dimension' is missing columns: ['Expected_Value_Type']",
        ),
    ],
)
def test_database_check_reports_lookup_structure_errors(
    tmp_path,
    schema_name,
    setup_sql,
    expected_description,
):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Measure_Cd", "Measure_Value"])
    workbook.active.append(["INN001", 125])
    workbook.save(candidate_path)

    engine = create_engine("sqlite:///:memory:")
    if setup_sql is not None:
        with engine.begin() as connection:
            connection.execute(text(setup_sql))

    config = make_database_type_config()
    lookup = config.database_lookups[0].model_copy(
        update={"schema_name": schema_name}
    )
    config = config.model_copy(update={"database_lookups": [lookup]})
    result = validate_excel(candidate_path, config, engine=engine)

    assert result.complete is False
    frame = validation_result_to_dataframe(result)
    not_run = frame.loc[frame["event_type"].eq("not_run")]
    assert not_run["result"].tolist() == ["NOT_RUN"]
    assert not_run["sheet_name"].isna().all()
    assert not_run["description"].tolist() == [expected_description]


@pytest.mark.parametrize(
    ("driver_message", "expected_description"),
    [
        (
            "Permission denied: provider details",
            "Database checks could not run because database access was denied",
        ),
        ("Connection timed out: provider details", "Database checks timed out"),
    ],
)
def test_database_connection_reports_safe_failure_description(
    tmp_path, monkeypatch, driver_message, expected_description
):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    engine = create_engine("sqlite:///:memory:")

    def fail_to_connect():
        raise RuntimeError(driver_message)

    monkeypatch.setattr(engine, "connect", fail_to_connect)
    result = validate_excel(
        candidate_path, make_database_type_config(), engine=engine
    )

    assert result.complete is False
    assert [
        (event.status, event.description)
        for event in result.not_run
        if event.rule_code == "database_lookup"
    ] == [("NOT_RUN", expected_description)]


def test_public_rule_catalogue_lists_all_builtin_checks():
    rules = list_available_rules()

    assert {rule["rule_code"] for rule in rules} == {
        "required_sheet",
        "extra_sheet",
        "expected_cell",
        "table_resolution",
        "column_header",
        "non_empty_data",
        "empty_row_pattern",
        "missing_value",
        "duplicate_value",
        "allowed_values",
        "forbidden_values",
        "missing_reference_sheet",
        "sheet_structure",
        "formula_difference",
        "formula_error",
            "pandas_load",
            "missing_column",
            "empty_table",
            "data_boundary",
            "max_length",
            "value_type",
            "conflicting_duplicate",
            "missing_identity_value",
            "required_filled_cells",
            "unexpected_formula",
            "values_in_reference",
        "feature_policy",
        "feature_detection_unavailable",
    }
    assert all(rule["attachment"] and rule["description"] for rule in rules)


def test_custom_rule_registration_runs_through_public_validator(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")

    rule_code = "custom_test_rule"

    def validator(context):
        return ValidationEvent(
            rule_code=context.rule_code,
            sheet_name="Data",
            description="Custom rule failed",
        )

    register_rule(rule_code, validator)
    try:
        assert rule_code in list_registered_rules()
        config = make_config(
            workbook_checks=[
                WorkbookCheck(
                    rule_code=rule_code,
                    enabled=True,
                    scope="all_sheets",
                )
            ]
        )
        result = validate_excel(
            candidate_path=candidate_path,
            config=config,
        )
    finally:
        unregister_rule(rule_code)

    assert [event.rule_code for event in result.errors] == [rule_code]


def test_validate_config_returns_a_validated_public_model():
    config = make_config()

    resolved = validate_config(config)

    assert resolved is config
    assert resolved.config_version == "1"


def test_validation_config_round_trips_through_mapping_and_json():
    config = make_config().model_copy(
        update={"reporting": ReportingPolicy(include_diagnostics=True)}
    )

    mapping = dump_validation_config(config, format="mapping")
    assert load_validation_config(mapping) == config

    encoded = dump_validation_config(config, format="json")
    assert load_validation_config(encoded) == config

    yaml_encoded = dump_validation_config(config, format="yaml")
    assert load_validation_config(yaml_encoded) == config


def test_get_config_schema_returns_versioned_public_schema():
    schema = get_config_schema()

    assert schema["$id"].endswith("/validation-config/v1")
    assert schema["title"] == "WorkbookValidationConfig"
    assert schema["type"] == "object"
    assert schema["additionalProperties"] is False
    assert schema["$defs"]["CrossTableCheck"]["properties"][
        "duplicate_reference_action"
    ]["enum"] == ["allow", "error"]
    assert "DatabaseLookup" in schema["$defs"]
    assert "DatabaseCheck" in schema["$defs"]
    assert "ReportingPolicy" in schema["$defs"]
    assert "database_lookups" in schema["properties"]
    assert "database_checks" in schema["properties"]
    assert "reporting" in schema["properties"]


def test_get_config_schema_rejects_unsupported_version():
    with pytest.raises(ConfigurationError):
        get_config_schema(version="2")


def test_list_profiles_returns_deterministic_profile_metadata(tmp_path):
    profile_path = tmp_path / "baseline.yaml"
    profile_path.write_text(
        dump_validation_config(
            make_config().model_copy(
                update={
                    "profile_name": "baseline",
                }
            ),
            format="yaml",
        ),
        encoding="utf-8",
    )

    assert list_profiles(tmp_path) == [
        {
            "name": "baseline",
            "config_version": "1",
            "path": str(profile_path),
        }
    ]


def test_validation_result_round_trips_through_mapping_and_json():
    result = ValidationResult(
        run_id="run-1",
        config_version="1",
        profile_name="profile",
        candidate_filename="candidate.xlsx",
    )

    mapping = dump_validation_result(result, format="mapping")
    assert load_validation_result(mapping) == result

    encoded = dump_validation_result(result, format="json")
    assert load_validation_result(encoded) == result
    incomplete = result.model_copy(update={"complete": False})
    assert incomplete.format_report().startswith("Validation incomplete")


def test_validation_result_to_dataframe_includes_events_and_metadata():
    result = ValidationResult(
        run_id="run-1",
        config_version="1",
        candidate_filename="candidate.xlsx",
        diagnostics=[DiagnosticEvent(code="feature_detected", description="Detected")],
        errors=[
            ValidationEvent(
                rule_code="required_cell",
                sheet_name="Data",
                cell_reference="A1",
                description="Value is required",
            )
        ],
    )

    default_frame = validation_result_to_dataframe(result)
    assert default_frame["event_type"].tolist() == ["error"]

    frame = validation_result_to_dataframe(result, include_diagnostics=True)

    assert list(frame["event_type"]) == ["error", "diagnostic"]
    assert frame.loc[0, "run_id"] == "run-1"
    assert frame["check"].tolist() == ["REQUIRED_CELL", "FEATURE_DETECTED"]
    assert frame.loc[0, "description"] == "Value is required"
    assert "status" not in frame.columns
    assert frame["result"].tolist() == ["FAILED", "RECORDED"]
    assert {"rule_code", "code", "complete", "reason"}.isdisjoint(frame.columns)
    assert frame.loc[0, "sheet_name"] == "Data"
    assert frame.loc[0, "reference_filename"] is None
    assert frame.loc[0, "is_valid"] == False  # noqa: E712


@pytest.mark.parametrize(
    ("code", "expected_check"),
    [
        ("CHARTS_DETECTED", "CHARTS"),
        ("EXTERNAL_LINKS_DETECTED", "EXTERNAL_LINKS"),
        ("MACROS_DETECTED", "MACROS"),
        ("MERGED_CELLS_DETECTED", "MERGED_CELLS"),
        ("NAMED_RANGES_DETECTED", "NAMED_RANGES"),
        ("PIVOT_TABLES_DETECTED", "PIVOT_TABLES"),
        ("MERGED_CELLS_DETECTION_UNAVAILABLE", "MERGED_CELLS_DETECTION_UNAVAILABLE"),
        ("CUSTOM_DETECTED", "CUSTOM_DETECTED"),
    ],
)
def test_diagnostic_check_name_in_report(code, expected_check):
    result = ValidationResult(
        processed_counts={f"code:{code}": 2},
        diagnostics=[DiagnosticEvent(code=code, description="Workbook feature")],
    )

    default_frame = validation_result_to_dataframe(result)
    assert default_frame.empty

    frame = validation_result_to_dataframe(result, include_diagnostics=True)

    assert frame["event_type"].tolist() == ["diagnostic", "summary"]
    assert frame["check"].tolist() == [expected_check, expected_check]
    assert frame["processed_count"].tolist() == [2, 2]
    assert frame["result"].tolist() == ["RECORDED", "RECORDED"]


def test_validation_event_omits_reason():
    event = ValidationEvent(rule_code="required_sheet")

    assert "reason" not in event.model_dump()


def test_validation_summary_result_reflects_rule_outcome():
    result = ValidationResult(
        processed_counts={
            "passed_rule": 10,
            "failed_rule": 10,
            "warning_rule": 10,
            "partial_rule": 10,
            "skipped_rule": 0,
            "unknown_rule": 0,
        },
        errors=[ValidationEvent(rule_code="failed_rule")],
        warnings=[
            ValidationEvent(rule_code="warning_rule", severity="warning"),
            ValidationEvent(rule_code="partial_rule", severity="warning"),
        ],
        not_run=[
            ValidationEvent(rule_code=rule, status="NOT_RUN", description=description)
            for rule, description in (
                ("failed_rule", "A required input was missing."),
                ("partial_rule", "Source table was unavailable."),
                ("skipped_rule", "Reference workbook is required for this check"),
                ("partial_rule", "Source table was unavailable."),
                ("partial_rule", "The database lookup timed out."),
                ("unknown_rule", ""),
            )
        ],
    )

    frame = validation_result_to_dataframe(result)
    summary = frame.loc[frame["event_type"] == "summary"].set_index("check")

    assert summary["result"].to_dict() == {
        "PASSED_RULE": "PASSED",
        "FAILED_RULE": "FAILED",
        "WARNING_RULE": "PASSED_WITH_WARNINGS",
        "PARTIAL_RULE": "INCOMPLETE",
        "SKIPPED_RULE": "NOT_RUN",
        "UNKNOWN_RULE": "NOT_RUN",
    }
    assert summary["issue_count"].to_dict() == {
        "PASSED_RULE": 0,
        "FAILED_RULE": 1,
        "WARNING_RULE": 1,
        "PARTIAL_RULE": 1,
        "SKIPPED_RULE": 0,
        "UNKNOWN_RULE": 0,
    }
    assert summary.loc["FAILED_RULE", "description"] == (
        "Some work did not run. A required input was missing."
    )
    assert summary.loc["PARTIAL_RULE", "description"] == (
        "Some work did not run. Source table was unavailable. | "
        "The database lookup timed out."
    )
    assert summary.loc["SKIPPED_RULE", "description"] == (
        "Reference workbook is required for this check"
    )
    assert summary.loc["UNKNOWN_RULE", "description"] == "See the not-run details."
    assert summary.loc[["PASSED_RULE", "WARNING_RULE"], "description"].isna().all()


@pytest.mark.parametrize(
    ("processed_count", "has_error", "expected_result", "expected_description"),
    [
        (0, False, "NOT_RUN", "See the not-run details."),
        (10, True, "FAILED", "Some work did not run. See the not-run details."),
    ],
)
def test_dimension_value_summary_points_to_detail(
    processed_count, has_error, expected_result, expected_description
):
    rule = "dimension_value"
    descriptions = ["Source table was unavailable.", "The database lookup timed out."]
    result = ValidationResult(
        processed_counts={rule: processed_count},
        errors=[ValidationEvent(rule_code=rule)] if has_error else [],
        not_run=[
            ValidationEvent(rule_code=rule, status="NOT_RUN", description=description)
            for description in descriptions
        ],
    )

    frame = validation_result_to_dataframe(result)
    summary = frame.loc[frame["event_type"].eq("summary")].iloc[0]

    assert summary["check"] == "DIMENSION_VALUE"
    assert summary["result"] == expected_result
    assert summary["description"] == expected_description
    assert frame.loc[frame["event_type"].eq("not_run"), "description"].tolist() == descriptions


def test_validate_excel_populates_audit_metadata(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"
    write_workbook(candidate_path, "Data")
    write_workbook(reference_path, "Data")
    config = make_config().model_copy(
        update={"profile_name": "profile"},
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
        candidate_version="candidate-v1",
        run_id="run-1",
    )

    assert result.run_id == "run-1"
    assert result.config_version == "1"
    assert result.profile_name == "profile"
    assert result.candidate_filename == "candidate.xlsx"
    assert result.reference_filename == "reference.xlsx"
    assert result.candidate_version == "candidate-v1"
    assert result.comparison == config.comparison


def test_validation_config_round_trips_through_yaml():
    config = make_config()

    encoded = dump_validation_config(config, format="yaml")

    assert load_validation_config(encoded) == config


def test_validation_config_merges_caller_overrides_over_profile():
    profile = make_config(
        extra_sheet_action="error",
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_error",
                enabled=True,
                scope="all_sheets",
                severity="error",
                options={"error_tokens": ["#DIV/0!"]},
            )
        ],
    )
    overrides = {
        "workbook_checks": [],
    }

    resolved = load_validation_config(
        overrides,
        compatibility_profile=profile,
    )

    assert resolved.workbook_checks == []
    assert resolved.sheet_policy.required_selectors == (
        profile.sheet_policy.required_selectors
    )


def test_validate_config_reports_a_public_field_path():
    with pytest.raises(ConfigurationError) as error:
        validate_config(
            {
                **make_config().model_dump(),
                "tables": [
                    {
                        "name": "outputs",
                        "column_validations": [
                            {
                                "column": "status",
                                "allowed_values": ["active"],
                                "forbidden_values": ["deleted"],
                            }
                        ],
                    }
                ],
            }
        )

    assert "tables[0].column_validations[0]" in str(error.value)


def test_validate_config_rejects_incomplete_data_boundary():
    config_data = make_config().model_dump()
    config_data["tables"] = [
        {
            "name": "outputs",
            "data_boundary": {
                "mode": "fixed_end_row",
            },
        }
    ]

    with pytest.raises(ConfigurationError) as error:
        validate_config(config_data)

    assert "tables[0].data_boundary" in str(error.value)


def test_validate_config_rejects_invalid_table_policy():
    config_data = make_config().model_dump()
    config_data["tables"] = [
        {
            "name": "outputs",
            "header_policy": {
                "required_columns": ["unit"],
                "extra_column_action": "reject",
            },
        }
    ]

    with pytest.raises(ConfigurationError) as error:
        validate_config(config_data)

    assert "tables[0].header_policy" in str(error.value)


def test_validate_config_rejects_invalid_runtime_policy():
    config_data = make_config().model_dump()
    config_data["runtime"]["macro_policy"] = "calculate"

    with pytest.raises(ConfigurationError) as error:
        validate_config(config_data)

    assert "runtime" in str(error.value)

    config_data = make_config().model_dump()
    config_data["runtime"]["missing_formula_cache_action"] = "ignore"

    with pytest.raises(ConfigurationError) as error:
        validate_config(config_data)

    assert "runtime" in str(error.value)


def test_workbook_check_validates_rule_options():
    with pytest.raises(ValueError):
        WorkbookCheck(
            rule_code="formula_error",
            enabled=True,
            scope="all_sheets",
            options={"error_tokens": "#DIV/0!"},
        )

    with pytest.raises(ValueError):
        WorkbookCheck(
            rule_code="formula_difference",
            enabled=True,
            scope="overlapping_sheets",
            options={"whitespace_policy": "semantic"},
        )

    with pytest.raises(ValueError):
        WorkbookCheck(
            rule_code="formula_difference",
            enabled=True,
            scope="overlapping_sheets",
            options={"unsupported": True},
        )

    with pytest.raises(ValueError):
        ExpectedCellCheck(
            name="status",
            locations=[
                CellLocation(
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    cell_reference="A1",
                )
            ],
            expected_value="active",
            fallback_strategy="first_match",
        )


def test_expected_cell_numeric_comparison_uses_configured_separators(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "1,000.50"
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "expected_cells": [
                ExpectedCellCheck(
                    name="amount",
                    locations=[
                        CellLocation(
                            sheet_selector=SheetSelector(
                                mode="exact",
                                value="Data",
                            ),
                            cell_reference="A1",
                        )
                    ],
                    expected_value=1000.5,
                    comparison=CellComparison(
                        mode="numeric",
                        options={
                            "decimal_separator": ".",
                            "thousands_separator": ",",
                            "allow_numeric_strings": True,
                        },
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True


def test_expected_cell_date_comparison_uses_configured_formats(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = datetime(2025, 1, 2)
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "expected_cells": [
                ExpectedCellCheck(
                    name="reporting_date",
                    locations=[
                        CellLocation(
                            sheet_selector=SheetSelector(
                                mode="exact",
                                value="Data",
                            ),
                            cell_reference="A1",
                        )
                    ],
                    expected_value="2025-01-02",
                    comparison=CellComparison(
                        mode="date",
                        options={
                            "accepted_formats": ["%Y-%m-%d"],
                        },
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True


def test_expected_cell_numeric_comparison_rejects_nonfinite_and_boolean_values(
    tmp_path,
):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "NaN"
    workbook.active["A2"] = True
    workbook.save(candidate_path)
    numeric_comparison = CellComparison(
        mode="numeric",
        options={
            "decimal_separator": ".",
            "thousands_separator": ",",
            "allow_numeric_strings": True,
        },
    )
    config = make_config().model_copy(
        update={
            "expected_cells": [
                ExpectedCellCheck(
                    name="not_nan",
                    locations=[
                        CellLocation(
                            sheet_selector=SheetSelector(
                                mode="exact",
                                value="Data",
                            ),
                            cell_reference="A1",
                        )
                    ],
                    expected_value=0,
                    comparison=numeric_comparison,
                ),
                ExpectedCellCheck(
                    name="not_boolean",
                    locations=[
                        CellLocation(
                            sheet_selector=SheetSelector(
                                mode="exact",
                                value="Data",
                            ),
                            cell_reference="A2",
                        )
                    ],
                    expected_value=1,
                    comparison=numeric_comparison,
                ),
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == [
        "expected_cell",
        "expected_cell",
    ]


def test_column_null_policy_error_reports_configured_null_tokens(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference"])
    workbook.active.append([" NULL "])
    workbook.active.append([""])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "comparison": ComparisonConfig(
                case_sensitive=False,
                accent_sensitive=True,
                trim_whitespace=True,
                collapse_internal_whitespace=False,
                empty_string_is_null=True,
                null_tokens=["NULL"],
                collation_name="mssql_case_insensitive",
            ),
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    column_definitions=[ColumnDefinition(name="reference")],
                    header_policy=HeaderPolicy(required_columns=["reference"]),
                    data_boundary=DataBoundary(
                        mode="fixed_end_row",
                        end_row=3,
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="reference",
                            null_policy="error",
                        )
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == [
        "missing_value",
        "missing_value",
    ]


def test_unique_values_follow_accent_insensitive_sql_policy(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference"])
    workbook.active.append(["cafe"])
    workbook.active.append(["café"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "comparison": ComparisonConfig(
                case_sensitive=False,
                accent_sensitive=False,
                trim_whitespace=True,
                collapse_internal_whitespace=True,
                empty_string_is_null=True,
                null_tokens=[],
                collation_name="mssql_case_insensitive_accent_insensitive",
            ),
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    column_definitions=[ColumnDefinition(name="reference")],
                    header_policy=HeaderPolicy(required_columns=["reference"]),
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["reference"],
                    ),
                    column_validations=[
                        ColumnValidation(column="reference", unique=True)
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == ["duplicate_value"]
    assert result.errors[0].cell_reference == "A3"


def test_expected_cell_rejects_unknown_comparison_mode():
    with pytest.raises(ValueError):
        CellComparison(mode="semantic")


def test_validate_excel_reports_expected_cell_excluded_by_enabled_rules(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    config = make_config().model_copy(
        update={
            "expected_cells": [
                ExpectedCellCheck(
                    name="status",
                    locations=[
                        CellLocation(
                            sheet_selector=SheetSelector(
                                mode="exact",
                                value="Data",
                            ),
                            cell_reference="A1",
                        )
                    ],
                    expected_value="ready",
                )
            ],
            "enabled_rules": ["formula_error"],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert len(result.not_run) == 1
    assert result.not_run[0].rule_code == "expected_cell"
    assert "disabled by configuration" in result.not_run[0].description


def test_validate_excel_reports_column_rules_excluded_by_enabled_rules(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit"])
    workbook.active.append(["Invalid"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "enabled_rules": ["formula_error"],
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit"],
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="unit",
                            required=True,
                            unique=True,
                            allowed_values=["£", "%"],
                            null_policy="allow",
                        )
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert {
        event.rule_code for event in result.not_run
    } == {
        "column_header",
        "missing_value",
        "duplicate_value",
        "allowed_values",
    }
    assert all("disabled by configuration" in event.description for event in result.not_run)


def test_validate_excel_reports_table_rules_excluded_by_enabled_rules(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Wrong"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "enabled_rules": ["formula_error"],
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["reference"],
                    ),
                    column_definitions=[
                        ColumnDefinition(
                            name="reference",
                            aliases=["Reference"],
                        ),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["reference"],
                    ),
                    data_presence="require_one_usable_row",
                    empty_row_rules=[
                        EmptyRowRule(rows=[2], blank_policy="none_only")
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert {
        event.rule_code for event in result.not_run
    } == {"column_header", "non_empty_data", "empty_row_pattern"}
    assert all("disabled by configuration" in event.description for event in result.not_run)


def test_validate_excel_standalone_reports_missing_required_sheet(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Other")

    result = validate_excel(
        candidate_path=candidate_path,
        config=make_config(required_sheet="Data"),
    )

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["required_sheet"]
    assert result.errors[0].status == "FAILED"


def test_validate_excel_standalone_accepts_required_sheet(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")

    result = validate_excel(
        candidate_path=candidate_path,
        config=make_config(required_sheet="Data"),
    )

    assert result.is_valid is True
    assert result.errors == []


def test_validate_excel_reports_extra_sheets_as_errors(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"
    write_workbook_with_sheets(candidate_path, ["Data", "Unexpected"])
    write_workbook_with_sheets(reference_path, ["Data"])

    result = validate_excel(
        candidate_path=candidate_path,
        config=make_config(extra_sheet_action="error"),
        reference_path=reference_path,
    )

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["extra_sheet"]


def test_extra_and_missing_reference_sheets_are_explicit_workbook_checks(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"
    candidate = openpyxl.Workbook()
    candidate.active.title = "Data"
    candidate.create_sheet("Additional")
    candidate.save(candidate_path)
    reference = openpyxl.Workbook()
    reference.active.title = "Data"
    reference.create_sheet("ReferenceOnly")
    reference.save(reference_path)

    config = make_config().model_copy(
        update={
            "workbook_checks": [
                WorkbookCheck(
                    rule_code="extra_sheet",
                    enabled=True,
                    scope="all_sheets",
                    severity="error",
                ),
                WorkbookCheck(
                    rule_code="missing_reference_sheet",
                    enabled=True,
                    scope="all_sheets",
                    severity="error",
                ),
            ]
        }
    )

    result = validate_excel(
        candidate_path,
        config,
        reference_path=reference_path,
    )

    assert {(event.rule_code, event.sheet_name) for event in result.errors} == {
        ("extra_sheet", "Additional"),
        ("missing_reference_sheet", "ReferenceOnly"),
    }


def test_sheet_policy_rejects_extra_sheet_action():
    data = make_config().model_dump()
    data["sheet_policy"]["extra_sheet_action"] = "error"

    with pytest.raises(ConfigurationError, match="extra_sheet_action"):
        validate_config(data)


def test_validate_excel_reports_extra_sheets_as_warnings(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"
    write_workbook_with_sheets(candidate_path, ["Data", "Unexpected"])
    write_workbook_with_sheets(reference_path, ["Data"])

    result = validate_excel(
        candidate_path=candidate_path,
        config=make_config(extra_sheet_action="warning"),
        reference_path=reference_path,
    )

    assert result.is_valid is True
    assert [event.rule_code for event in result.warnings] == ["extra_sheet"]


def test_reference_validation_uses_reference_sheets_when_selectors_are_empty(
    tmp_path,
):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"
    write_workbook_with_sheets(candidate_path, ["Data", "Unexpected"])
    write_workbook_with_sheets(reference_path, ["Data"])
    config = make_config(extra_sheet_action="error").model_copy(
        update={
            "sheet_policy": SheetPolicy(
                required_selectors=[],
                ignored_selectors=[],
                selector_match_action="all",
            )
        }
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert [event.sheet_name for event in result.errors] == ["Unexpected"]


def test_reference_validation_accepts_matching_sheets_with_empty_selectors(
    tmp_path,
):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"
    write_workbook_with_sheets(candidate_path, ["Data"])
    write_workbook_with_sheets(reference_path, ["Data"])
    config = make_config(extra_sheet_action="error").model_copy(
        update={
            "sheet_policy": SheetPolicy(
                required_selectors=[],
                ignored_selectors=[],
                selector_match_action="all",
            )
        }
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert result.errors == []


def test_validate_excel_ignores_configured_extra_sheets(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook_with_sheets(candidate_path, ["Data", "Metadata"])

    result = validate_excel(
        candidate_path=candidate_path,
        config=make_config(
            extra_sheet_action="error",
            ignored_selectors=[SheetSelector(mode="exact", value="Metadata")],
        ),
    )

    assert result.is_valid is True
    assert result.errors == []


def test_validate_excel_reports_disabled_workbook_check(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_error",
                enabled=False,
                scope="all_sheets",
            )
        ]
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert result.errors == []
    assert len(result.not_run) == 1
    assert result.not_run[0].rule_code == "formula_error"
    assert "disabled by configuration" in result.not_run[0].description


def test_validate_excel_reports_rule_excluded_by_enabled_rules(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    config = make_config(
        workbook_checks=[
                WorkbookCheck(
                    rule_code="formula_error",
                    enabled=True,
                    scope="all_sheets",
                    options={"error_tokens": ["#DIV/0!"]},
                )
        ]
    ).model_copy(update={"enabled_rules": []})

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert len(result.not_run) == 1
    assert result.not_run[0].rule_code == "formula_error"
    assert "disabled by configuration" in result.not_run[0].description


def test_validate_excel_reports_configured_formula_errors(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "#DIV/0!"
    workbook.save(candidate_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_error",
                enabled=True,
                scope="all_sheets",
                options={"error_tokens": ["#DIV/0!"]},
            )
        ]
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert len(result.errors) == 1
    assert result.errors[0].rule_code == "formula_error"
    assert result.errors[0].sheet_name == "Data"
    assert result.errors[0].cell_reference == "A1"
    assert result.errors[0].row_number == 1
    assert result.errors[0].column_number == 1
    assert result.errors[0].actual_value == "#DIV/0!"
    assert result.errors[0].expected_value is None
    assert result.errors[0].description == "Excel error value found: #DIV/0!"
    assert result.errors[0].severity == "error"


@pytest.mark.parametrize(
    "scope, expected_sheets",
    [
        ("all_sheets", {"Data", "Other"}),
        ({"type": "selected_sheets", "sheets": ["Data"]}, {"Data"}),
        ({"type": "sheet_pattern", "pattern": r"^Data$"}, {"Data"}),
    ],
)
def test_formula_error_honors_sheet_scope(tmp_path, scope, expected_sheets):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "#VALUE!"
    other = workbook.create_sheet("Other")
    other["A1"] = "#VALUE!"
    workbook.save(candidate_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_error",
                enabled=True,
                scope=scope,
                options={"error_tokens": ["#VALUE!"]},
            )
        ]
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert {event.sheet_name for event in result.errors} == expected_sheets


@pytest.mark.parametrize(
    "scope, expected_cells",
    [
        ("all_sheets", {"Data_2026!A1", "Summary!A1", "Data_2026!B1"}),
        (
            {"type": "selected_sheets", "sheets": ["Data_2026"]},
            {"Data_2026!A1", "Data_2026!B1"},
        ),
        (
            {"type": "sheet_pattern", "pattern": r"^Data_"},
            {"Data_2026!A1", "Data_2026!B1"},
        ),
    ],
)
def test_workbook_forbidden_values_scans_scoped_cells(
    tmp_path,
    scope,
    expected_cells,
):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data_2026"
    sheet = workbook.active
    sheet["A1"] = "Test account"
    sheet["B1"] = 12345
    summary = workbook.create_sheet("Summary")
    summary["A1"] = "status Deprecated"
    workbook.save(candidate_path)

    config = make_config(required_sheet="Data_2026").model_copy(
        update={
            "sheet_policy": SheetPolicy(
                required_selectors=[],
                ignored_selectors=[],
                selector_match_action="all",
            ),
            "workbook_checks": [
                WorkbookCheck(
                    rule_code="forbidden_values",
                    enabled=True,
                    scope=scope,
                    severity="error",
                    options={
                        "forbidden_patterns": ["^Test", "Deprecated$", "^12345$"],
                    },
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert {
        f"{event.sheet_name}!{event.cell_reference}"
        for event in result.errors
    } == expected_cells
    assert all(event.expected_value in {"^Test", "Deprecated$", "^12345$"} for event in result.errors)
    assert all("matches forbidden pattern" in event.description for event in result.errors)


def test_workbook_forbidden_values_rejects_invalid_options():
    with pytest.raises(ValueError, match="requires forbidden_patterns as a list"):
        WorkbookCheck(
            rule_code="forbidden_values",
            enabled=True,
            scope="all_sheets",
            options={"forbidden_patterns": "^Test"},
        )
    with pytest.raises(ValueError, match="invalid forbidden pattern"):
        WorkbookCheck(
            rule_code="forbidden_values",
            enabled=True,
            scope="all_sheets",
            options={"forbidden_patterns": ["["]},
        )
    with pytest.raises(ValueError, match="must not be empty"):
        WorkbookCheck(
            rule_code="forbidden_values",
            enabled=True,
            scope="all_sheets",
            options={"forbidden_patterns": []},
        )


def test_workbook_check_rejects_invalid_sheet_scope_pattern():
    with pytest.raises(ValueError, match="invalid sheet pattern"):
        WorkbookCheck(
            rule_code="formula_error",
            enabled=True,
            scope={"type": "sheet_pattern", "pattern": "["},
            options={"error_tokens": ["#VALUE!"]},
        )


def test_formula_error_filters_native_excel_errors_by_configured_tokens(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "#REF!"
    workbook.active["A2"] = "#VALUE!"
    workbook.save(candidate_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_error",
                enabled=True,
                scope="all_sheets",
                options={"error_tokens": ["#REF!"]},
            )
        ]
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.actual_value for event in result.errors] == ["#REF!"]


def test_validate_excel_applies_formula_error_warning_severity(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "#DIV/0!"
    workbook.save(candidate_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_error",
                enabled=True,
                scope="all_sheets",
                severity="warning",
                options={"error_tokens": ["#DIV/0!"]},
            )
        ]
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert result.errors == []
    assert len(result.warnings) == 1
    assert result.warnings[0].severity == "warning"
    assert result.warnings[0].actual_value == "#DIV/0!"


def test_formula_error_is_not_run_when_formula_cache_is_missing(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "=1+1"
    workbook.save(candidate_path)

    result = validate_excel(
        candidate_path=candidate_path,
        config=make_config(
            workbook_checks=[
                WorkbookCheck(
                    rule_code="formula_error",
                    enabled=True,
                    scope="all_sheets",
                    options={"error_tokens": ["#DIV/0!"]},
                )
            ]
        ),
    )

    assert result.is_valid is True
    assert len(result.not_run) == 1
    assert result.not_run[0].rule_code == "formula_error"
    assert "workbook has no cached value" in result.not_run[0].description
    assert result.not_run[0].cell_reference == "A1"
    assert result.not_run[0].row_number == 1

    frame = validation_result_to_dataframe(result)
    formula_error_rows = frame.loc[frame["check"] == "FORMULA_ERROR"]
    assert formula_error_rows["event_type"].tolist() == ["summary"]
    assert formula_error_rows.iloc[0]["result"] == "NOT_RUN"
    assert "workbook has no cached value" in formula_error_rows.iloc[0]["description"]


def test_formula_error_accepts_cached_empty_string_result(tmp_path):
    source_path = tmp_path / "source.xlsx"
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = '=IF(1=1,"","")'
    workbook.save(source_path)

    with ZipFile(source_path) as source_zip, ZipFile(
        candidate_path,
        "w",
        compression=ZIP_DEFLATED,
    ) as target_zip:
        for item in source_zip.infolist():
            content = source_zip.read(item.filename)
            if item.filename == "xl/worksheets/sheet1.xml":
                content = content.replace(
                    b'<c r="A1">',
                    b'<c r="A1" t="str">',
                )
            target_zip.writestr(item, content)

    result = validate_excel(
        candidate_path=candidate_path,
        config=make_config(
            workbook_checks=[
                WorkbookCheck(
                    rule_code="formula_error",
                    enabled=True,
                    scope="all_sheets",
                    options={"error_tokens": ["#DIV/0!"]},
                )
            ]
        ),
    )

    assert result.is_valid is True
    assert result.errors == []
    assert result.not_run == []


def test_formula_error_fails_when_formula_cache_is_missing_and_policy_is_error(
    tmp_path,
):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "=1+1"
    workbook.active["A2"] = "=2+2"
    workbook.save(candidate_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_error",
                enabled=True,
                scope="all_sheets",
                options={"error_tokens": ["#DIV/0!"]},
            )
        ]
    ).model_copy(
        update={
            "runtime": make_config().runtime.model_copy(
                update={"missing_formula_cache_action": "error"}
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert len(result.errors) == 2
    assert {event.rule_code for event in result.errors} == {"formula_error"}
    assert {event.cell_reference for event in result.errors} == {"A1", "A2"}
    assert all(
        "workbook has no cached value" in event.description
        for event in result.errors
    )

    frame = validation_result_to_dataframe(result)
    formula_error_rows = frame.loc[frame["check"] == "FORMULA_ERROR"]
    assert formula_error_rows["event_type"].tolist() == ["summary"]
    assert formula_error_rows.iloc[0]["result"] == "FAILED"
    assert formula_error_rows.iloc[0]["issue_count"] == 2
    assert (
        "workbook has no cached values"
        in formula_error_rows.iloc[0]["description"]
    )


def test_validate_excel_reports_missing_reference_sheet(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"
    write_workbook_with_sheets(candidate_path, ["Data"])
    write_workbook_with_sheets(reference_path, ["Data", "Required_From_Template"])

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="missing_reference_sheet",
                enabled=True,
                scope="all_sheets",
            )
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == [
        "missing_reference_sheet"
    ]
    assert result.errors[0].sheet_name == "Required_From_Template"


def test_validate_excel_reports_formula_differences(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"

    candidate = openpyxl.Workbook()
    candidate.active.title = "Data"
    candidate.active["B1"] = "=SUM(A1)"
    candidate.save(candidate_path)

    reference = openpyxl.Workbook()
    reference.active.title = "Data"
    reference.active["B1"] = "=SUM(A2)"
    reference.save(reference_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_difference",
                enabled=True,
                scope="overlapping_sheets",
            )
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == [
        "formula_difference"
    ]
    assert result.errors[0].sheet_name == "Data"
    assert result.errors[0].cell_reference == "B1"
    assert result.errors[0].actual_value == "=SUM(A1)"
    assert result.errors[0].expected_value == "=SUM(A2)"
    assert result.errors[0].description == "Formula changed"


@pytest.mark.parametrize(
    ("reference_value", "candidate_value", "description"),
    [
        ("literal", "=SUM(A1)", "Formula added"),
        ("=SUM(A1)", "literal", "Formula removed"),
    ],
)
def test_formula_difference_classifies_formula_transitions(
    tmp_path,
    reference_value,
    candidate_value,
    description,
):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"
    for path, value in (
        (candidate_path, candidate_value),
        (reference_path, reference_value),
    ):
        workbook = openpyxl.Workbook()
        workbook.active.title = "Data"
        workbook.active["B1"] = value
        workbook.save(path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_difference",
                enabled=True,
                scope="overlapping_sheets",
            )
        ]
    )
    result = validate_excel(candidate_path, config, reference_path)

    assert result.errors[0].description == description


def test_unexpected_formula_reports_formula_in_filled_input_cell(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Inputs"
    workbook.active["A1"] = "=SUM(B1:B2)"
    workbook.active["A1"].fill = PatternFill(
        fill_type="solid",
        fgColor="FFFFFF00",
    )
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "sheet_policy": SheetPolicy(
                required_selectors=[],
                ignored_selectors=[],
                selector_match_action="all",
            ),
            "workbook_checks": [
                WorkbookCheck(
                    rule_code="unexpected_formula",
                    enabled=True,
                    scope="all_sheets",
                    options={
                        "fill_colors": ["#FFFF00"],
                        "tolerance_percent": 0,
                    },
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("unexpected_formula", "A1"),
    ]


def test_reference_formula_check_is_not_run_without_reference_workbook(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_difference",
                enabled=True,
                scope="overlapping_sheets",
            )
        ]
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert len(result.not_run) == 1
    assert result.not_run[0].description == "Reference workbook is required for this check"


def test_validate_excel_accepts_identical_array_formulas(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"

    for path in (candidate_path, reference_path):
        workbook = openpyxl.Workbook()
        workbook.active.title = "Data"
        workbook.active["A3"] = ArrayFormula(ref="A3", text="=SUM(A1:A2)")
        workbook.save(path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_difference",
                enabled=True,
                scope="overlapping_sheets",
            )
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert result.is_valid is True
    assert result.errors == []


def test_formula_difference_exports_array_formula_text_without_range_metadata(
    tmp_path,
):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"
    for path, formula in (
        (candidate_path, "=SUM(A1:A3)"),
        (reference_path, "=SUM(A1:A2)"),
    ):
        workbook = openpyxl.Workbook()
        workbook.active.title = "Data"
        workbook.active["A3"] = ArrayFormula(ref="A3", text=formula)
        workbook.save(path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_difference",
                enabled=True,
                scope="overlapping_sheets",
            )
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert len(result.errors) == 1
    event = result.errors[0]
    assert event.expected_value == "=SUM(A1:A2)"

    frame = validation_result_to_dataframe(result)
    difference = frame.loc[
        (frame["check"] == "FORMULA_DIFFERENCE")
        & (frame["event_type"] == "error")
    ].iloc[0]
    assert difference["expected_value"] == "=SUM(A1:A2)"


def test_validate_excel_ignores_formula_whitespace_differences(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"

    for path, formula in (
        (candidate_path, "= 1+1"),
        (reference_path, "=1+1"),
    ):
        workbook = openpyxl.Workbook()
        workbook.active.title = "Data"
        workbook.active["A1"] = formula
        workbook.save(path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_difference",
                enabled=True,
                scope="overlapping_sheets",
            )
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert result.is_valid is True
    assert result.errors == []


def test_validate_excel_supports_exact_formula_comparison(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"

    for path, formula in (
        (candidate_path, "= 1+1"),
        (reference_path, "=1+1"),
    ):
        workbook = openpyxl.Workbook()
        workbook.active.title = "Data"
        workbook.active["A1"] = formula
        workbook.save(path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_difference",
                enabled=True,
                scope="overlapping_sheets",
                options={"whitespace_policy": "exact"},
            )
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == [
        "formula_difference"
    ]


def test_validate_excel_reports_expected_cell_difference(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    workbook = openpyxl.load_workbook(candidate_path)
    workbook["Data"]["A1"] = "actual"
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "expected_cells": [
                ExpectedCellCheck(
                    name="status",
                    locations=[
                        CellLocation(
                            sheet_selector=SheetSelector(
                                mode="exact",
                                value="Data",
                            ),
                            cell_reference="A1",
                        )
                    ],
                    expected_value="expected",
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["expected_cell"]
    assert result.errors[0].cell_reference == "A1"
    assert result.errors[0].actual_value == "actual"
    assert result.errors[0].expected_value == "expected"


def test_validate_excel_reports_missing_table_header(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit", "Other"])
    workbook.active["Z11"]
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    required=True,
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                        ColumnDefinition(
                            name="reference",
                            aliases=["Reference"],
                        ),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit", "reference"],
                        match_mode="contains_in_order",
                        extra_column_action="allowed",
                        missing_column_action="error",
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["column_header"]
    assert result.errors[0].sheet_name == "Data"
    assert result.errors[0].actual_value == ["Unit", "Other"]
    assert result.errors[0].description == (
        "Table 'outputs' is missing required columns: reference"
    )


def test_validate_excel_reports_table_header_order_separately(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference", "Unit"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                        ColumnDefinition(
                            name="reference",
                            aliases=["Reference"],
                        ),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit", "reference"],
                        match_mode="contains_in_order",
                        extra_column_action="allowed",
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["column_header"]
    assert result.errors[0].description == (
        "Table 'outputs' required columns are out of order; "
        "expected order: unit, reference"
    )


def test_validate_excel_reports_missing_required_table(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Outputs",
                    ),
                    required=True,
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="reference"),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["reference"],
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["table_resolution"]
    assert result.errors[0].description == (
        "Required table 'outputs' did not resolve"
    )

    disabled_config = config.model_copy(update={"enabled_rules": []})
    disabled_result = validate_excel(
        candidate_path=candidate_path,
        config=disabled_config,
    )
    frame = validation_result_to_dataframe(disabled_result)
    skipped = frame.loc[
        (frame["check"] == "TABLE_RESOLUTION")
        & (frame["event_type"] == "not_run")
    ]
    assert skipped["description"].tolist() == [
        "Table resolution for 'outputs' is disabled by configuration"
    ]
    summary = frame.loc[
        (frame["check"] == "TABLE_RESOLUTION")
        & (frame["event_type"] == "summary")
    ]
    assert summary["result"].tolist() == ["NOT_RUN"]
    assert summary["processed_count"].tolist() == [0]


def test_validate_excel_does_not_validate_tables_on_ignored_sheets(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook_with_sheets(candidate_path, ["Data", "Metadata"])

    config = make_config(
        ignored_selectors=[
            SheetSelector(mode="exact", value="Metadata"),
        ],
    ).model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Metadata",
                    ),
                    required=True,
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="reference"),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["reference"],
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["table_resolution"]


def test_sheet_structure_ignores_blank_cells_outside_content(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"

    candidate = openpyxl.Workbook()
    candidate.active.title = "Data"
    candidate.active["A1"] = "value"
    candidate.active["Z11"].fill = PatternFill(
        fill_type="solid",
        fgColor="FFFF00",
    )
    candidate.save(candidate_path)

    reference = openpyxl.Workbook()
    reference.active.title = "Data"
    reference.active["A1"] = "value"
    reference.save(reference_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="sheet_structure",
                enabled=True,
                scope="overlapping_sheets",
            )
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert result.is_valid is True


def test_expected_cell_reports_excel_error_value_mismatch(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "#DIV/0!"
    workbook.save(candidate_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_error",
                enabled=True,
                scope="all_sheets",
                options={"error_tokens": ["#DIV/0!"]},
            )
        ],
    ).model_copy(
        update={
            "expected_cells": [
                ExpectedCellCheck(
                    name="value",
                    locations=[
                        CellLocation(
                            sheet_selector=SheetSelector(
                                mode="exact",
                                value="Data",
                            ),
                            cell_reference="A1",
                        )
                    ],
                    expected_value="expected",
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == [
        "expected_cell",
        "formula_error",
    ]
    assert result.errors[0].actual_value == "#DIV/0!"
    assert result.errors[0].expected_value == "expected"
    assert result.not_run == []


def test_validate_excel_reports_required_table_without_data(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit", "Reference"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    required=True,
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                        ColumnDefinition(
                            name="reference",
                            aliases=["Reference"],
                        ),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit", "reference"],
                    ),
                    data_presence="require_one_usable_row",
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["non_empty_data"]
    assert result.errors[0].sheet_name == "Data"


def test_validate_excel_reports_disallowed_column_values(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit"])
    workbook.active.append(["£"])
    workbook.active.append(["GBP"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit"],
                        match_mode="contains_any_order",
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="unit",
                            allowed_values=["£", "%"],
                            null_policy="allow",
                        )
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["allowed_values"]
    assert result.errors[0].cell_reference == "A3"
    assert result.errors[0].actual_value == "GBP"


def test_column_values_use_case_and_whitespace_normalization(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit", "Reference"])
    workbook.active.append([" ml ", "ABC"])
    workbook.active.append(["Ml", " abc "])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["reference"],
                    ),
                    column_definitions=[
                        ColumnDefinition(name="unit"),
                        ColumnDefinition(name="reference"),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit", "reference"],
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="unit",
                            allowed_values=["Ml"],
                        ),
                        ColumnValidation(
                            column="reference",
                            unique=True,
                        ),
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == ["duplicate_value"]
    assert result.errors[0].cell_reference == "B3"


def test_column_values_use_accent_normalization_when_configured(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Status"])
    workbook.active.append(["cafe"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "comparison": ComparisonConfig(
                case_sensitive=False,
                accent_sensitive=False,
                trim_whitespace=True,
                collapse_internal_whitespace=False,
                empty_string_is_null=True,
                null_tokens=[],
                collation_name="mssql_case_insensitive_ai",
            ),
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="status"),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["status"],
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="status",
                            allowed_values=["café"],
                        )
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True


def test_null_tokens_use_configured_case_and_whitespace_policy(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference"])
    workbook.active.append(["N/A"])
    workbook.active.append([" n/a "])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "comparison": ComparisonConfig(
                case_sensitive=False,
                accent_sensitive=True,
                trim_whitespace=True,
                collapse_internal_whitespace=False,
                empty_string_is_null=True,
                null_tokens=["N/A"],
                collation_name="mssql_case_insensitive",
            ),
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="reference"),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["reference"],
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="reference",
                            unique=True,
                            null_policy="allow",
                        )
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True


def test_column_definition_can_override_comparison_policy(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Status"])
    workbook.active.append(["active"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "comparison": ComparisonConfig(
                case_sensitive=True,
                accent_sensitive=True,
                trim_whitespace=True,
                collapse_internal_whitespace=False,
                empty_string_is_null=True,
                null_tokens=[],
                collation_name="case_sensitive",
            ),
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(
                            name="status",
                            comparison=ComparisonConfig(
                                case_sensitive=False,
                                accent_sensitive=True,
                                trim_whitespace=True,
                                collapse_internal_whitespace=False,
                                empty_string_is_null=True,
                                null_tokens=[],
                                collation_name="case_insensitive",
                            ),
                        ),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["status"],
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="status",
                            allowed_values=["Active"],
                        )
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True


def test_column_rules_are_not_run_when_headers_cannot_resolve(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Wrong"])
    workbook.active.append(["GBP"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit"],
                        match_mode="contains_any_order",
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="unit",
                            allowed_values=["£", "%"],
                            null_policy="allow",
                        )
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == ["column_header"]
    assert len(result.not_run) == 1
    assert result.not_run[0].rule_code == "allowed_values"
    assert "the column was not found" in result.not_run[0].description


def test_validate_excel_reports_required_and_duplicate_column_values(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit"])
    workbook.active.append([None])
    workbook.active.append(["£"])
    workbook.active.append(["£"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit"],
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="unit",
                            required=True,
                            unique=True,
                            null_policy="allow",
                        )
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == [
        "missing_value",
        "duplicate_value",
    ]
    assert result.errors[0].cell_reference == "A2"
    assert result.errors[1].cell_reference == "A4"


def test_validate_excel_reports_sheet_structure_differences(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"

    candidate = openpyxl.Workbook()
    candidate.active.title = "Data"
    candidate.active["A1"] = "value"
    candidate.save(candidate_path)

    reference = openpyxl.Workbook()
    reference.active.title = "Data"
    reference.active["B1"] = "value"
    reference.save(reference_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="sheet_structure",
                enabled=True,
                scope="overlapping_sheets",
            )
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["sheet_structure"]
    assert result.errors[0].sheet_name == "Data"
    assert result.errors[0].actual_value == {
        "max_row": 1,
        "max_column": 1,
    }
    assert result.errors[0].expected_value == {
        "max_row": 1,
        "max_column": 2,
    }


def test_dependent_formula_check_is_not_run_when_structure_fails(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"

    candidate = openpyxl.Workbook()
    candidate.active.title = "Data"
    candidate.active["A1"] = "value"
    candidate.active["B1"] = "=SUM(A1)"
    candidate.save(candidate_path)

    reference = openpyxl.Workbook()
    reference.active.title = "Data"
    reference.active["A1"] = "value"
    reference.active["B1"] = "=SUM(A2)"
    reference.active["C1"] = "extra"
    reference.save(reference_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_difference",
                enabled=True,
                scope="overlapping_sheets",
                depends_on=["sheet_structure"],
            ),
            WorkbookCheck(
                rule_code="sheet_structure",
                enabled=True,
                scope="overlapping_sheets",
            ),
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert [event.rule_code for event in result.errors] == ["sheet_structure"]
    assert len(result.not_run) == 1
    assert result.not_run[0].rule_code == "formula_difference"
    assert result.not_run[0].description == (
        "Formula comparison skipped because the sheet structure differs from the reference"
    )
    assert result.not_run[0].expected_value == ["sheet_structure"]


def test_dependent_formula_check_only_skips_sheets_with_structure_failures(
    tmp_path,
):
    candidate_path = tmp_path / "candidate.xlsx"
    reference_path = tmp_path / "reference.xlsx"

    candidate = openpyxl.Workbook()
    candidate.active.title = "Data"
    candidate.active["A1"] = "value"
    candidate.create_sheet("Other")["A1"] = "=SUM(A1)"
    candidate.save(candidate_path)

    reference = openpyxl.Workbook()
    reference.active.title = "Data"
    reference.active["A1"] = "value"
    reference.active["B1"] = "extra"
    reference.create_sheet("Other")["A1"] = "=SUM(A2)"
    reference.save(reference_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_difference",
                enabled=True,
                scope="overlapping_sheets",
                depends_on=["sheet_structure"],
            ),
            WorkbookCheck(
                rule_code="sheet_structure",
                enabled=True,
                scope="overlapping_sheets",
            ),
        ]
    )

    result = validate_excel(
        candidate_path=candidate_path,
        reference_path=reference_path,
        config=config,
    )

    assert [(event.rule_code, event.sheet_name) for event in result.errors] == [
        ("sheet_structure", "Data"),
        ("formula_difference", "Other"),
    ]
    assert [
        (event.rule_code, event.sheet_name)
        for event in result.not_run
    ] == [("formula_difference", "Data")]
    assert result.not_run[0].description == (
        "Formula comparison skipped because the sheet structure differs from the reference"
    )


def test_rule_dependencies_reject_cycles():
    config = make_config(workbook_checks=[]).model_dump(mode="json")
    config["workbook_checks"] = [
        {
            "rule_code": "first",
            "enabled": True,
            "scope": "all_sheets",
            "depends_on": ["second"],
        },
        {
            "rule_code": "second",
            "enabled": True,
            "scope": "all_sheets",
            "depends_on": ["first"],
        },
    ]

    with pytest.raises(ConfigurationError, match="cycles"):
        validate_config(config)


def test_validate_excel_runs_dataframe_max_length_check(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Measurements"
    workbook.active.append(["Measure_Value"])
    workbook.active.append(["x" * 4001])
    workbook.save(candidate_path)

    config = make_config(required_sheet="Measurements").model_copy(
        update={
            "tables": [
                TableConfig(
                    name="measurements",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Measurements",
                    ),
                    header_row=1,
                    column_definitions=[ColumnDefinition(name="Measure_Value")],
                    header_policy=HeaderPolicy(
                        required_columns=["Measure_Value"],
                    ),
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Value"],
                    ),
                    load_policy=DataFrameLoadPolicy(enabled=True),
                    column_validations=[
                        ColumnValidation(
                            column="Measure_Value",
                            max_length=4000,
                        )
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["max_length"]
    assert result.errors[0].sheet_name == "Measurements"
    assert result.errors[0].cell_reference == "A2"
    assert result.errors[0].row_number == 2
    assert len(result.errors[0].actual_value) == 4000
    assert result.errors[0].expected_value == 4000


def test_unique_column_validation_runs_without_explicit_header_policy(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "O_Outputs"
    sheet = workbook.active
    sheet.append(["Measure_Value"])
    sheet.append([1])
    sheet.append([2])
    sheet.append([1])
    workbook.save(candidate_path)

    config = make_config(required_sheet="O_Outputs").model_copy(
        update={
            "enabled_rules": ["duplicate_value", "pandas_load"],
            "tables": [
                TableConfig(
                    name="Stuff",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="O_Outputs",
                    ),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["Measure_Value"],
                        infer_columns=True,
                    ),
                    column_definitions=[ColumnDefinition(name="Measure_Value")],
                    column_validations=[
                        ColumnValidation(column="Measure_Value", unique=True)
                    ],
                    load_policy=DataFrameLoadPolicy(enabled=True),
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == ["duplicate_value"]
    assert result.errors[0].cell_reference == "A4"


def test_configured_table_loads_without_optional_dataframe_checks(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference"])
    workbook.active.append(["A"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    header_policy=HeaderPolicy(required_columns=["reference"]),
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["reference"],
                    ),
                    load_policy=None,
                )
            ]
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert result.is_valid is True
    assert result.processed_counts["pandas_load"] == 1


def test_inferred_columns_drive_unique_and_null_policy(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    sheet = workbook.active
    sheet.append(["Process_Cd"])
    sheet.append(["NA"])
    sheet.append([" NA "])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "comparison": ComparisonConfig(
                case_sensitive=False,
                accent_sensitive=True,
                trim_whitespace=True,
                collapse_internal_whitespace=False,
                empty_string_is_null=True,
                null_tokens=["NA"],
                collation_name="mssql_case_insensitive",
            ),
            "tables": [
                TableConfig(
                    name="processes",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    header_policy=HeaderPolicy(),
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        infer_columns=True,
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="Process_Cd",
                            unique=True,
                            null_policy="ignore",
                        )
                    ],
                )
            ],
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert result.errors == []


def test_missing_inferred_validation_column_is_reported(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Other"])
    workbook.active.append(["value"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    header_policy=HeaderPolicy(),
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        infer_columns=True,
                    ),
                    column_validations=[
                        ColumnValidation(column="Process_Cd", unique=True)
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == ["missing_column"]
    assert "Process_Cd" in result.errors[0].description


def test_empty_loaded_table_is_reported_as_warning(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    header_policy=HeaderPolicy(required_columns=["reference"]),
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["reference"],
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert result.errors == []
    assert [event.rule_code for event in result.warnings] == ["empty_table"]


def test_pandas_load_failure_is_reported(tmp_path, monkeypatch):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference"])
    workbook.active.append(["A"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    header_policy=HeaderPolicy(required_columns=["reference"]),
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["reference"],
                    ),
                )
            ]
        }
    )

    import dataprepkit.validation.workbook as workbook_validation

    def fail_read_excel(*args, **kwargs):
        raise ValueError("bad table")

    monkeypatch.setattr(workbook_validation.pd, "read_excel", fail_read_excel)

    result = validate_excel(candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == ["pandas_load"]
    assert result.errors[0].actual_value == "bad table"


def test_validate_excel_runs_cross_table_values_check(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    source = workbook.active
    source.title = "Source"
    source.append(["reference"])
    source.append(["missing"])
    lookup = workbook.create_sheet("Lookup")
    lookup.append(["reference"])
    lookup.append(["known"])
    workbook.save(candidate_path)

    def table(name, sheet_name):
        return TableConfig(
            name=name,
            sheet_selector=SheetSelector(mode="exact", value=sheet_name),
            header_row=1,
            column_definitions=[ColumnDefinition(name="reference")],
            header_policy=HeaderPolicy(required_columns=["reference"]),
            data_boundary=DataBoundary(
                mode="last_non_empty_row",
                columns=["reference"],
            ),
            load_policy=DataFrameLoadPolicy(),
        )

    config = make_config(required_sheet="Source").model_copy(
        update={
            "tables": [table("source", "Source"), table("lookup", "Lookup")],
            "cross_table_checks": [
                CrossTableCheck(
                    name="source_references_exist",
                    source_table="source",
                    source_column="reference",
                    reference_table="lookup",
                    reference_column="reference",
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == [
        "values_in_reference"
    ]
    assert result.errors[0].actual_value == "missing"
    assert result.errors[0].sheet_name == "Source"
    assert result.errors[0].cell_reference == "A2"
    summaries = validation_result_to_dataframe(result)
    summary = summaries[
        (summaries["event_type"] == "summary")
        & (summaries["check"] == "VALUES_IN_REFERENCE")
    ].iloc[0]
    assert summary["processed_count"] == 1
    assert summary["issue_count"] == 1


def test_cross_table_check_unions_multiple_sheet_matches(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    source = workbook.active
    source.title = "Source 1"
    source.append(["reference"])
    source.append(["Known A"])
    source.append(["Known B"])
    source_2 = workbook.create_sheet("Source 2")
    source_2.append(["reference"])
    source_2.append(["Known C"])
    lookup_1 = workbook.create_sheet("Lookup 1")
    lookup_1.append(["reference"])
    lookup_1.append(["Known A"])
    lookup_2 = workbook.create_sheet("Lookup 2")
    lookup_2.append(["reference"])
    lookup_2.append(["Known B"])
    lookup_2.append(["Known C"])
    workbook.save(candidate_path)

    def table(name, pattern):
        return TableConfig(
            name=name,
            sheet_selector=SheetSelector(mode="regex", value=pattern),
            header_row=1,
            column_definitions=[ColumnDefinition(name="reference")],
            header_policy=HeaderPolicy(required_columns=["reference"]),
            data_boundary=DataBoundary(mode="last_non_empty_row", columns=["reference"]),
            load_policy=DataFrameLoadPolicy(),
        )

    config = make_config(required_sheet="Source 1").model_copy(
        update={
            "tables": [table("source", r"Source [12]"), table("lookup", r"Lookup [12]")],
            "cross_table_checks": [
                CrossTableCheck(
                    name="references_exist",
                    source_table="source",
                    source_column="reference",
                    reference_table="lookup",
                    reference_column="reference",
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.errors == []
    assert result.processed_counts["values_in_reference"] == 3


def test_cross_table_check_can_reject_duplicate_reference_values(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    source = workbook.active
    source.title = "Source"
    source.append(["reference"])
    source.append(["Known"])
    lookup = workbook.create_sheet("Lookup")
    lookup.append(["reference"])
    lookup.append(["Known"])
    lookup.append([" known "])
    workbook.save(candidate_path)

    def table(name, sheet_name):
        return TableConfig(
            name=name,
            sheet_selector=SheetSelector(mode="exact", value=sheet_name),
            header_row=1,
            column_definitions=[ColumnDefinition(name="reference")],
            header_policy=HeaderPolicy(required_columns=["reference"]),
            data_boundary=DataBoundary(mode="last_non_empty_row", columns=["reference"]),
            load_policy=DataFrameLoadPolicy(),
        )

    config = make_config(required_sheet="Source").model_copy(
        update={
            "tables": [table("source", "Source"), table("lookup", "Lookup")],
            "cross_table_checks": [
                CrossTableCheck(
                    name="unique_lookup",
                    source_table="source",
                    source_column="reference",
                    reference_table="lookup",
                    reference_column="reference",
                    duplicate_reference_action="error",
                )
            ],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == [
        "values_in_reference"
    ]
    assert result.errors[0].sheet_name == "Lookup"
    assert result.errors[0].cell_reference == "A3"


def test_cross_table_check_requires_configured_tables():
    config = make_config().model_dump(mode="json")
    config["cross_table_checks"] = [
        {
            "name": "missing_table_check",
            "source_table": "source",
            "source_column": "reference",
            "reference_table": "lookup",
            "reference_column": "reference",
        }
    ]

    with pytest.raises(ConfigurationError, match="configured tables"):
        validate_config(config)


def test_disabled_cross_table_check_is_not_run(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Source"
    workbook.active.append(["reference"])
    workbook.active.append(["missing"])
    lookup = workbook.create_sheet("Lookup")
    lookup.append(["reference"])
    lookup.append(["known"])
    workbook.save(candidate_path)

    def table(name, sheet_name):
        return TableConfig(
            name=name,
            sheet_selector=SheetSelector(mode="exact", value=sheet_name),
            header_row=1,
            column_definitions=[ColumnDefinition(name="reference")],
            header_policy=HeaderPolicy(required_columns=["reference"]),
            data_boundary=DataBoundary(
                mode="last_non_empty_row",
                columns=["reference"],
            ),
            load_policy=DataFrameLoadPolicy(),
        )

    config = make_config(required_sheet="Source").model_copy(
        update={
            "tables": [table("source", "Source"), table("lookup", "Lookup")],
            "cross_table_checks": [
                CrossTableCheck(
                    name="disabled_check",
                    source_table="source",
                    source_column="reference",
                    reference_table="lookup",
                    reference_column="reference",
                )
            ],
            "enabled_rules": [],
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.errors == []
    assert result.not_run[-1].rule_code == "values_in_reference"
    assert result.not_run[-1].description.endswith("is disabled")


def test_reference_structure_check_is_not_run_without_reference_workbook(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="sheet_structure",
                enabled=True,
                scope="overlapping_sheets",
            )
        ]
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert len(result.not_run) == 1
    assert result.not_run[0].description == "Reference workbook is required for this check"

    frame = validation_result_to_dataframe(result)
    summary = frame.loc[
        frame["event_type"].eq("summary") & frame["check"].eq("SHEET_STRUCTURE")
    ].iloc[0]
    assert summary["result"] == "NOT_RUN"
    assert summary["description"] == result.not_run[0].description


def test_reference_rule_is_not_run_without_reference_workbook(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="missing_reference_sheet",
                enabled=True,
                scope="all_sheets",
            )
        ]
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert len(result.not_run) == 1
    assert result.not_run[0].description == "Reference workbook is required for this check"


def test_validate_excel_reports_non_blank_configured_empty_row(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit", "Reference"])
    workbook.active.append(["£", "A"])
    workbook.active.append([None, "Unexpected"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                        ColumnDefinition(
                            name="reference",
                            aliases=["Reference"],
                        ),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit", "reference"],
                    ),
                    empty_row_rules=[
                        EmptyRowRule(
                            rows=[3],
                            excluded_columns=["A"],
                            blank_policy="blank_strings",
                        )
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == [
        "empty_row_pattern"
    ]
    assert result.errors[0].cell_reference == "B3"


def test_validate_excel_enforces_exact_header_order(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference", "Unit"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                        ColumnDefinition(
                            name="reference",
                            aliases=["Reference"],
                        ),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit", "reference"],
                        match_mode="exact_order",
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["column_header"]


def test_validate_excel_accepts_any_header_order(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference", "Unit"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                        ColumnDefinition(
                            name="reference",
                            aliases=["Reference"],
                        ),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit", "reference"],
                        match_mode="contains_any_order",
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True


def test_validate_excel_reports_extra_table_headers(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit", "Extra"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit"],
                        extra_column_action="error",
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["column_header"]
    assert result.errors[0].actual_value == "Extra"


def test_validate_excel_reports_duplicate_table_headers(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit", "Unit"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit"],
                        match_mode="contains_any_order",
                    ),
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["column_header"]
    assert "duplicate" in result.errors[0].description


def test_column_rules_respect_excel_table_data_boundary(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    sheet = workbook.active
    sheet.append(["Reference", "Status"])
    sheet.append(["A", "Valid"])
    sheet.append(["B", "Invalid"])
    sheet.add_table(Table(displayName="Outputs", ref="A1:B2"))
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="excel_table",
                        table_name="Outputs",
                    ),
                    column_definitions=[
                        ColumnDefinition(name="status"),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["reference", "status"],
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="status",
                            forbidden_values=["Invalid"],
                        )
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True


def test_missing_excel_table_boundary_is_reported(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Reference"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="excel_table",
                        table_name="MissingTable",
                    ),
                    column_definitions=[
                        ColumnDefinition(name="reference"),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["reference"],
                    ),
                    data_presence="require_one_usable_row",
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == [
        "table_resolution",
    ]
    assert result.not_run[0].rule_code == "non_empty_data"


def test_column_rules_respect_fixed_table_data_boundary(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Unit"])
    workbook.active.append(["Invalid"])
    workbook.active.append(["£"])
    workbook.active.append(["£"])
    workbook.active.append(["Invalid_After_Boundary"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="fixed_end_row",
                        end_row=4,
                    ),
                    column_definitions=[
                        ColumnDefinition(name="unit", aliases=["Unit"]),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["unit"],
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="unit",
                            allowed_values=["£", "%"],
                            null_policy="allow",
                        )
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == ["allowed_values"]
    assert result.errors[0].cell_reference == "A2"


def test_forbidden_values_and_patterns_match_with_sheet_pattern_selector(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data_2024"
    sheet = workbook.active
    sheet.append(["Status"])
    sheet.append(["Closed"])
    sheet.append(["Test account"])
    sheet.append(["Old Deprecated"])
    sheet.append(["Open"])
    other = workbook.create_sheet("Summary")
    other.append(["Status"])
    other.append(["Closed"])
    workbook.save(candidate_path)

    config = make_config(required_sheet="Data_2024").model_copy(
        update={
            "tables": [
                TableConfig(
                    name="accounts",
                    sheet_selector=SheetSelector(
                        mode="sheet_pattern",
                        value=r"^Data_",
                    ),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["status"],
                    ),
                    column_definitions=[ColumnDefinition(name="status")],
                    header_policy=HeaderPolicy(required_columns=["status"]),
                    column_validations=[
                        ColumnValidation(
                            column="status",
                            forbidden_values=["Closed"],
                            forbidden_patterns=["^Test", "Deprecated$"],
                        )
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.actual_value for event in result.errors] == [
        "Closed",
        "Test account",
        "Old Deprecated",
    ]
    assert result.errors[0].expected_value == ["Closed"]
    assert result.errors[1].expected_value == "^Test"
    assert result.errors[1].description == "Value matches forbidden pattern: ^Test"
    assert result.errors[2].expected_value == "Deprecated$"
    assert {event.sheet_name for event in result.errors} == {"Data_2024"}


def test_last_non_empty_row_can_infer_columns_and_explicit_columns_win(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    sheet = workbook.active
    sheet.append(["Unit", "Status"])
    sheet.append(["Ml", "Open"])
    sheet.append(["Ml", "Closed"])
    sheet.append([None, "Closed after explicit boundary"])
    workbook.save(candidate_path)

    base_table = dict(
        name="outputs",
        sheet_selector=SheetSelector(mode="exact", value="Data"),
        header_row=1,
        column_definitions=[
            ColumnDefinition(name="unit"),
            ColumnDefinition(name="status"),
        ],
        header_policy=HeaderPolicy(required_columns=["unit", "status"]),
        column_validations=[
            ColumnValidation(
                column="status",
                forbidden_values=["Closed", "Closed after explicit boundary"],
            )
        ],
    )

    inferred_config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    **base_table,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        infer_columns=True,
                    ),
                )
            ]
        }
    )
    inferred_result = validate_excel(candidate_path, config=inferred_config)
    assert [event.cell_reference for event in inferred_result.errors] == [
        "B3",
        "B4",
    ]

    explicit_config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    **base_table,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["unit"],
                        infer_columns=True,
                    ),
                )
            ]
        }
    )
    explicit_result = validate_excel(candidate_path, config=explicit_config)
    assert [event.cell_reference for event in explicit_result.errors] == ["B3"]


def test_inferred_columns_are_available_to_column_validations(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    sheet = workbook.active
    sheet.append(["Status", "Code"])
    sheet.append(["Open", "A"])
    sheet.append(["Test blocked", "A"])
    sheet.append([None, "B"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        infer_columns=True,
                    ),
                    header_policy=HeaderPolicy(),
                    column_validations=[
                        ColumnValidation(
                            column="status",
                            required=True,
                            forbidden_patterns=["^Test"],
                        ),
                        ColumnValidation(column="code", unique=True),
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("forbidden_values", "A3"),
        ("missing_value", "A4"),
        ("duplicate_value", "B3"),
    ]
    assert result.not_run == []


def test_conditional_value_types_validate_text_and_numeric_inputs(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    sheet = workbook.active
    sheet.append(["Unit", "Measure_Value"])
    sheet.append(["Text", "hello"])
    sheet.append(["Text", 125])
    sheet.append(["Number", 125])
    sheet.append(["Number", "TBC"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="measurements",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        infer_columns=True,
                    ),
                    column_validations=[
                        ColumnValidation(
                            column="Measure_Value",
                            value_type="text",
                            when={"column": "Unit", "equals": "Text"},
                        ),
                        ColumnValidation(
                            column="Measure_Value",
                            value_type="numeric",
                            when={"column": "Unit", "not_equals": "Text"},
                        ),
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("value_type", "B3"),
        ("value_type", "B5"),
    ]


def test_conflicting_duplicate_table_validation_reports_different_values(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    sheet = workbook.active
    sheet.append(["Measure_Cd", "Organisation_Cd", "Measure_Value"])
    sheet.append(["INN001", "AFW", 100])
    sheet.append(["INN001", "AFW", 125])
    sheet.append(["INN001", "AFW", 100])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="measurements",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        infer_columns=True,
                    ),
                    table_validations=[
                        TableValidation(
                            rule_code="conflicting_duplicate",
                            key_columns=ColumnSelector(
                                mode="pattern",
                                pattern=r".*_Cd$",
                            ),
                            value_columns=["Measure_Value"],
                        )
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("conflicting_duplicate", "C3"),
    ]


def test_conflicting_duplicate_reports_incomplete_identity_and_skips_group(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    sheet = workbook.active
    sheet.append(["Measure_Cd", "Organisation_Cd", "Measure_Value"])
    sheet.append(["INN001", None, 100])
    sheet.append(["INN001", None, 125])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="measurements",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        infer_columns=True,
                    ),
                    table_validations=[
                        TableValidation(
                            rule_code="conflicting_duplicate",
                            key_columns=ColumnSelector(
                                mode="pattern",
                                pattern=r".*_Cd$",
                            ),
                            value_columns=["Measure_Value"],
                        )
                    ],
                )
            ],
            "rule_severity": {
                "missing_identity_value": "error",
            },
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == [
        "missing_identity_value",
        "missing_identity_value",
    ]
    assert all(
        event.cell_reference == cell
        for event, cell in zip(result.errors, ["B2", "B3"])
    )


def test_required_filled_cells_reports_blank_matching_fill(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Inputs"
    sheet["A1"] = "Provided"
    sheet["A1"].fill = PatternFill(fill_type="solid", fgColor="FFFFFF00")
    sheet["A2"].fill = PatternFill(fill_type="solid", fgColor="FFFFFF00")
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "sheet_policy": SheetPolicy(
                required_selectors=[],
                ignored_selectors=[],
                selector_match_action="all",
            ),
            "workbook_checks": [
                WorkbookCheck(
                    rule_code="required_filled_cells",
                    enabled=True,
                    scope="all_sheets",
                    options={
                        "fill_colors": ["#FFFF00"],
                        "tolerance_percent": 0,
                    },
                )
            ],
            "enabled_rules": None,
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("required_filled_cells", "A2"),
    ]


def test_required_filled_cells_normalises_theme_fill_to_hex(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Inputs"
    sheet["A1"].fill = PatternFill(
        fill_type="solid",
        fgColor=Color(theme=1),
    )
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "sheet_policy": SheetPolicy(
                required_selectors=[],
                ignored_selectors=[],
                selector_match_action="all",
            ),
            "workbook_checks": [
                WorkbookCheck(
                    rule_code="required_filled_cells",
                    enabled=True,
                    scope="all_sheets",
                    options={
                        "fill_colors": ["#FFFFFF"],
                        "tolerance_percent": 0,
                    },
                )
            ],
            "enabled_rules": None,
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("required_filled_cells", "A1"),
    ]


def test_unexpected_formula_normalises_theme_fill_to_hex(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Inputs"
    sheet["A1"] = "=1"
    sheet["A1"].fill = PatternFill(
        fill_type="solid",
        fgColor=Color(theme=1),
    )
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "sheet_policy": SheetPolicy(
                required_selectors=[],
                ignored_selectors=[],
                selector_match_action="all",
            ),
            "workbook_checks": [
                WorkbookCheck(
                    rule_code="unexpected_formula",
                    enabled=True,
                    scope="all_sheets",
                    options={
                        "fill_colors": ["#FFFFFF"],
                        "tolerance_percent": 0,
                    },
                )
            ],
            "enabled_rules": None,
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert [(event.rule_code, event.cell_reference) for event in result.errors] == [
        ("unexpected_formula", "A1"),
    ]


def test_required_filled_cells_validates_hex_and_tolerance_options():
    with pytest.raises(ValueError, match="hexadecimal colors"):
        WorkbookCheck(
            rule_code="required_filled_cells",
            enabled=True,
            scope="all_sheets",
            options={"fill_colors": ["yellow"]},
        )
    with pytest.raises(ValueError, match="between 0 and 100"):
        WorkbookCheck(
            rule_code="required_filled_cells",
            enabled=True,
            scope="all_sheets",
            options={"fill_colors": ["#FFFF00"], "tolerance_percent": 101},
        )


def test_unexpected_formula_validates_fill_options():
    with pytest.raises(ValueError, match="fill_colors"):
        WorkbookCheck(
            rule_code="unexpected_formula",
            enabled=True,
            scope="all_sheets",
            options={},
        )


def test_missing_required_column_is_structural_but_does_not_block_load(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Present"])
    workbook.active.append(["value"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(mode="exact", value="Data"),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        infer_columns=True,
                    ),
                    header_policy=HeaderPolicy(
                        required_columns=["Missing"],
                    ),
                    column_validations=[
                        ColumnValidation(column="Missing", unique=True),
                    ],
                )
            ]
        }
    )

    result = validate_excel(candidate_path, config=config)

    assert any(event.rule_code == "column_header" for event in result.errors)
    assert result.processed_counts["pandas_load"] == 1
    assert any(
        event.rule_code == "duplicate_value" and event.status == "NOT_RUN"
        for event in result.not_run
    )


def test_forbidden_patterns_reject_invalid_and_empty_patterns():
    with pytest.raises(ValueError, match="invalid forbidden pattern"):
        ColumnValidation(column="status", forbidden_patterns=["["])
    with pytest.raises(ValueError, match="cannot contain empty patterns"):
        ColumnValidation(column="status", forbidden_patterns=[""])
    with pytest.raises(ValueError, match="must not be empty"):
        ColumnValidation(column="status", forbidden_patterns=[])
    with pytest.raises(ValueError, match="mutually exclusive"):
        ColumnValidation(
            column="status",
            allowed_values=["Open"],
            forbidden_patterns=["^Test"],
        )


def test_data_presence_is_not_run_when_boundary_column_cannot_resolve(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.append(["Wrong"])
    workbook.active.append(["value"])
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "tables": [
                TableConfig(
                    name="outputs",
                    sheet_selector=SheetSelector(
                        mode="exact",
                        value="Data",
                    ),
                    header_row=1,
                    data_boundary=DataBoundary(
                        mode="last_non_empty_row",
                        columns=["reference"],
                    ),
                    column_definitions=[
                        ColumnDefinition(name="reference", aliases=["Reference"]),
                    ],
                    header_policy=HeaderPolicy(
                        required_columns=["reference"],
                    ),
                    data_presence="require_one_usable_row",
                )
            ]
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in result.errors] == ["column_header"]
    assert len(result.not_run) == 1
    assert result.not_run[0].rule_code == "non_empty_data"
    assert "data boundary could not be resolved" in result.not_run[0].description


def test_validate_excel_stops_when_cell_scan_limit_is_exceeded(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "first"
    workbook.active["A2"] = "second"
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert result.complete is False
    assert [event.rule_code for event in result.errors] == [
        "WORKBOOK_LIMIT_ERROR"
    ]
    assert result.errors[0].actual_value == 2
    assert result.errors[0].expected_value == 1


def test_scan_limit_counts_stored_cells_not_inflated_dimensions(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1048576"] = "tail"
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert result.complete is True


def test_read_only_workbook_validation_uses_public_api(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active["A1"] = "#DIV/0!"
    workbook.save(candidate_path)

    config = make_config(
        workbook_checks=[
            WorkbookCheck(
                rule_code="formula_error",
                enabled=True,
                scope="all_sheets",
                options={"error_tokens": ["#DIV/0!"]},
            )
        ]
    ).model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=True,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert result.errors[0].cell_reference == "A1"


def test_feature_policy_reports_merged_cells(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.merge_cells("A1:B1")
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    merged_cells={"action": "error"},
                ),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["merged_cells"]
    assert result.errors[0].description == "Merged cell range detected: A1:B1"
    assert result.errors[0].sheet_name == "Data"
    assert result.errors[0].cell_reference == "A1:B1"


@pytest.mark.parametrize(
    "scope, expected_sheets",
    [
        ({"type": "all_sheets"}, {"Data_2024", "Summary"}),
        ({"type": "selected_sheets", "sheets": ["Data_2024"]}, {"Data_2024"}),
        ({"type": "sheet_pattern", "pattern": r"^Data_"}, {"Data_2024"}),
    ],
)
def test_feature_policy_scopes_merged_cells(tmp_path, scope, expected_sheets):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data_2024"
    workbook.active.merge_cells("A1:B1")
    summary = workbook.create_sheet("Summary")
    summary.merge_cells("C2:D2")
    workbook.save(candidate_path)

    config = make_config(required_sheet="Data_2024").model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    merged_cells={"action": "error", "scope": scope},
                ),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert {event.sheet_name for event in result.errors} == expected_sheets
    assert all(
        event.description == "Merged cell range detected: " + event.cell_reference
        for event in result.errors
    )


def test_feature_policy_rejects_invalid_merged_cell_sheet_pattern():
    with pytest.raises(ValueError, match="invalid sheet pattern"):
        WorkbookFeaturePolicy(
            merged_cells={
                "action": "warning",
                "scope": {"type": "sheet_pattern", "pattern": "["},
            }
        )


def test_feature_policy_rejects_scalar_merged_cells_action():
    with pytest.raises(ValueError):
        WorkbookFeaturePolicy(merged_cells="warning")


def test_feature_policy_warning_does_not_invalidate_result(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.merge_cells("A1:B1")
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    merged_cells={"action": "warning"},
                ),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert [event.rule_code for event in result.warnings] == ["merged_cells"]
    assert result.warnings[0].description == "Merged cell range detected: A1:B1"
    assert result.warnings[0].sheet_name == "Data"
    assert result.warnings[0].cell_reference == "A1:B1"
    assert result.diagnostics == []


def test_feature_policy_ignore_records_a_diagnostic(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.active.title = "Data"
    workbook.active.merge_cells("A1:B1")
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    merged_cells={"action": "ignore"},
                ),
            ),
            "reporting": ReportingPolicy(include_diagnostics=True),
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert result.include_diagnostics is True
    assert result.warnings == []
    assert [event.code for event in result.diagnostics] == [
        "MERGED_CELLS_DETECTED",
    ]

    frame = validation_result_to_dataframe(result)
    diagnostic = frame.loc[frame["event_type"] == "diagnostic"].iloc[0]
    assert diagnostic["check"] == "MERGED_CELLS"
    assert diagnostic["sheet_name"] == "Data"
    assert diagnostic["cell_reference"] == "A1:B1"
    assert diagnostic["description"] == "Merged cell range detected: A1:B1"
    assert diagnostic["processed_count"] == 1

    summaries = frame.loc[
        (frame["event_type"] == "summary")
        & frame["check"].str.startswith("MERGED_CELLS")
    ]
    assert summaries["check"].tolist() == ["MERGED_CELLS"]
    assert summaries["processed_count"].tolist() == [1]
    assert summaries["issue_count"].tolist() == [0]
    assert summaries["result"].tolist() == ["RECORDED"]
    assert summaries[["sheet_name", "cell_reference"]].isna().all().all()
    assert "severity" not in frame.columns

    restored = load_validation_result(dump_validation_result(result, format="json"))
    assert restored.diagnostics[0].sheet_name == "Data"
    assert restored.diagnostics[0].cell_reference == "A1:B1"


@pytest.mark.parametrize("action, bucket", [("error", "errors"), ("warning", "warnings")])
def test_feature_policy_reports_broader_detected_features(
    tmp_path,
    action,
    bucket,
):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Data"
    sheet["A1"] = 1
    chart = BarChart()
    chart.add_data(Reference(sheet, min_col=1, min_row=1, max_row=1))
    sheet.add_chart(chart, "C1")
    workbook.defined_names.add(
        DefinedName("data_value", attr_text="Data!$A$1")
    )
    workbook.save(candidate_path)

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    charts=action,
                    named_ranges=action,
                ),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert sorted(event.rule_code for event in getattr(result, bucket)) == [
        "charts",
        "named_ranges",
    ]
    assert {event.description.split(": ")[-1] for event in getattr(result, bucket)} == {
        "charts",
        "data_value refers to Data!$A$1",
    }
    named_range = next(
        event
        for event in getattr(result, bucket)
        if event.rule_code == "named_ranges"
    )
    assert named_range.sheet_name == "Data"
    assert named_range.cell_reference == "$A$1"
    assert named_range.actual_value == "data_value refers to Data!$A$1"


def test_named_range_with_invalid_reference_does_not_abort_validation(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    workbook.defined_names.add(
        DefinedName("broken_range", attr_text="#REF!:#REF!")
    )
    workbook.save(candidate_path)
    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(named_ranges="warning"),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert len(result.warnings) == 1
    event = result.warnings[0]
    assert event.rule_code == "named_ranges"
    assert event.actual_value == "broken_range refers to #REF!:#REF!"
    assert event.sheet_name is None
    assert event.cell_reference is None


def test_sheet_scoped_named_range_reports_its_location(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Data"
    sheet["A1"] = 1
    sheet.defined_names.add(DefinedName("local_value", attr_text="$A$1"))
    workbook.save(candidate_path)
    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(named_ranges="warning"),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert len(result.warnings) == 1
    event = result.warnings[0]
    assert event.rule_code == "named_ranges"
    assert event.sheet_name == "Data"
    assert event.cell_reference == "$A$1"
    assert event.actual_value == "local_value refers to $A$1"


@pytest.mark.parametrize("action, bucket", [("error", "errors"), ("warning", "warnings")])
def test_feature_policy_reports_unavailable_detection(
    tmp_path,
    monkeypatch,
    action,
    bucket,
):
    from dataprepkit.validation import workbook as workbook_module

    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    monkeypatch.setattr(
        workbook_module,
        "_detected_features",
            lambda workbook, path, *args: iter(
            [("charts", "Data", None, None, "feature reader unavailable")]
        ),
    )
    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    unavailable_action=action,
                ),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert [event.rule_code for event in getattr(result, bucket)] == [
        "charts_detection_unavailable",
    ]
    assert "feature reader unavailable" in getattr(result, bucket)[0].description


def test_feature_policy_ignores_unavailable_detection_with_diagnostic(
    tmp_path,
    monkeypatch,
):
    from dataprepkit.validation import workbook as workbook_module

    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data")
    monkeypatch.setattr(
        workbook_module,
        "_detected_features",
            lambda workbook, path, *args: iter(
            [("charts", "Data", None, None, "feature reader unavailable")]
        ),
    )
    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    unavailable_action="ignore",
                ),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert [event.code for event in result.diagnostics] == [
        "CHARTS_DETECTION_UNAVAILABLE",
    ]


def _add_package_fixture_member(source, target, member_name):
    with ZipFile(source) as source_zip, ZipFile(
        target,
        "w",
        compression=ZIP_DEFLATED,
    ) as target_zip:
        for item in source_zip.infolist():
            target_zip.writestr(item, source_zip.read(item.filename))
        target_zip.writestr(member_name, b"<fixture />")


def test_feature_policy_reports_external_link_and_pivot_package_fixtures(
    tmp_path,
):
    source_path = tmp_path / "source.xlsx"
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(source_path, "Data")
    _add_package_fixture_member(
        source_path,
        candidate_path,
        "xl/externalLinks/externalLink1.xml",
    )
    pivot_path = tmp_path / "candidate_with_pivot.xlsx"
    _add_package_fixture_member(
        candidate_path,
        pivot_path,
        "xl/pivotTables/pivotTable1.xml",
    )

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    external_links="error",
                    pivot_tables="error",
                ),
            )
        }
    )

    result = validate_excel(candidate_path=pivot_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == [
        "external_links",
        "pivot_tables",
    ]
    assert {event.description.split(": ")[-1] for event in result.errors} == {
        "external_links",
        "pivot_tables",
    }


def test_feature_policy_lists_external_link_targets(tmp_path):
    source_path = tmp_path / "source.xlsx"
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(source_path, "Data")
    with ZipFile(source_path) as source_zip, ZipFile(
        candidate_path,
        "w",
        compression=ZIP_DEFLATED,
    ) as target_zip:
        for item in source_zip.infolist():
            target_zip.writestr(item, source_zip.read(item.filename))
        target_zip.writestr(
            "xl/externalLinks/externalLink1.xml",
            (
                b'<externalLink xmlns="http://schemas.openxmlformats.org/'
                b'spreadsheetml/2006/main" xmlns:r="http://schemas.openxml'
                b'formats.org/officeDocument/2006/relationships">'
                b'<externalBook r:id="rId1" /></externalLink>'
            ),
        )
        target_zip.writestr(
            "xl/externalLinks/_rels/externalLink1.xml.rels",
            (
                b'<Relationships xmlns="http://schemas.openxmlformats.org/'
                b'package/2006/relationships">'
                b'<Relationship Id="rId1" Type="external" '
                b'Target="https://example.test/source.xlsx" />'
                b'</Relationships>'
            ),
        )

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    external_links="warning",
                ),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert len(result.warnings) == 1
    assert result.warnings[0].actual_value == "https://example.test/source.xlsx"
    assert "https://example.test/source.xlsx" in result.warnings[0].description


def test_feature_policy_reports_macro_enabled_file_fixture(tmp_path):
    source_path = tmp_path / "source.xlsx"
    candidate_path = tmp_path / "candidate.xlsm"
    write_workbook(source_path, "Data")
    shutil.copyfile(source_path, candidate_path)

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=False,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(macros="error"),
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["macros"]
    assert "macros" in result.errors[0].description


def test_feature_policy_reports_read_only_unavailable_features(tmp_path):
    source_path = tmp_path / "source.xlsx"
    candidate_path = tmp_path / "candidate.xlsx"
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Data"
    sheet["A1"] = 1
    sheet.merge_cells("A1:B1")
    workbook.save(source_path)
    _add_package_fixture_member(
        source_path,
        candidate_path,
        "xl/charts/chart1.xml",
    )
    pivot_path = tmp_path / "candidate_with_pivot.xlsx"
    _add_package_fixture_member(
        candidate_path,
        pivot_path,
        "xl/pivotTables/pivotTable1.xml",
    )

    config = make_config().model_copy(
        update={
            "runtime": RuntimePolicy(
                max_cells_scanned=1000,
                read_only=True,
                macro_policy="reject",
                missing_formula_cache_action="not_run",
                feature_policy=WorkbookFeaturePolicy(
                    unavailable_action="error",
                ),
            )
        }
    )

    result = validate_excel(candidate_path=pivot_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == [
        "charts_detection_unavailable",
        "pivot_tables_detection_unavailable",
        "merged_cells_detection_unavailable",
    ]
    assert {
        event.description.split(" for ")[-1].split(":")[0]
        for event in result.errors
    } == {"charts", "pivot_tables", "merged_cells"}


def test_validate_excel_supports_regex_sheet_selectors(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook(candidate_path, "Data_2025")

    config = make_config(required_sheet="^Data_[0-9]{4}$").model_copy(
        update={
            "sheet_policy": SheetPolicy(
                required_selectors=[
                    SheetSelector(
                        mode="regex",
                        value="^Data_[0-9]{4}$",
                    )
                ],
                ignored_selectors=[],
                selector_match_action="all",
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is True
    assert result.errors == []


def test_validate_excel_reports_multiple_selector_matches(tmp_path):
    candidate_path = tmp_path / "candidate.xlsx"
    write_workbook_with_sheets(candidate_path, ["Data_2024", "Data_2025"])

    config = make_config().model_copy(
        update={
            "sheet_policy": SheetPolicy(
                required_selectors=[
                    SheetSelector(
                        mode="regex",
                        value="^Data_[0-9]{4}$",
                    )
                ],
                ignored_selectors=[],
                selector_match_action="error_on_multiple",
            )
        }
    )

    result = validate_excel(candidate_path=candidate_path, config=config)

    assert result.is_valid is False
    assert [event.rule_code for event in result.errors] == ["sheet_selector"]
    assert result.errors[0].actual_value == 2
