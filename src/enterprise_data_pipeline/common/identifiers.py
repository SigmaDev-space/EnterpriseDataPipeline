import re

IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_identifier(value: str, field_name: str) -> str:
    """
    Validate a Databricks catalog or schema identifier.
    """

    if not isinstance(value, str) or not IDENTIFIER_PATTERN.fullmatch(value):
        raise ValueError(
            f"Invalid {field_name}. "
            "Use letters, numbers, and underscores; "
            "the first character must be a letter or underscore."
        )

    return value


def validate_catalog_schema(
    catalog: str,
    schema: str,
) -> tuple[str, str]:

    catalog = validate_identifier(catalog, "catalog")
    schema = validate_identifier(schema, "schema")

    return catalog, schema
