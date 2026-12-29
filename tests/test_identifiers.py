import pytest

from enterprise_data_pipeline.common.identifiers import (
    validate_catalog_schema,
    validate_identifier,
)


def test_valid_identifier():
    assert validate_identifier("project_work", "catalog") == "project_work"


def test_valid_identifier_with_underscore():
    assert validate_identifier("_project_work", "catalog") == "_project_work"


@pytest.mark.parametrize(
    "value",
    [
        "",
        "project-work",
        "project work",
        "project.work",
        "project;DROP TABLE",
        "123project",
    ],
)
def test_invalid_identifier(value):
    with pytest.raises(ValueError):
        validate_identifier(value, "catalog")


def test_valid_catalog_and_schema():
    assert validate_catalog_schema(
        "project_work",
        "dev",
    ) == ("project_work", "dev")


def test_invalid_schema():
    with pytest.raises(ValueError):
        validate_catalog_schema(
            "project_work",
            "dev;DROP TABLE",
        )
