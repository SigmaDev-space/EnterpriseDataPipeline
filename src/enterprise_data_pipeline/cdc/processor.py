from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from pyspark.sql.window import Window

ENTITY_PRIMARY_KEYS = {
    "customers": "customer_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "products": "product_id",
}

CDC_COLUMNS = {"_cdc_sequence", "_is_deleted"}

SYSTEM_COLUMNS = {
    "_cdc_sequence",
    "_is_deleted",
    "_ingestion_timestamp",
    "_source_file",
    "_rescued_data",
}


def prepare_silver_tables(
    spark: SparkSession,
    catalog: str,
    schema: str,
) -> None:
    """Add CDC tracking columns and enable Delta Change Data Feed."""

    for entity in ENTITY_PRIMARY_KEYS:
        table = f"{catalog}.{schema}.silver_{entity}"

        if not spark.catalog.tableExists(table):
            raise ValueError(f"Silver table does not exist: {table}. Run the Silver transformation stage first.")

        existing_columns = {field.name for field in spark.table(table).schema.fields}

        missing_columns = CDC_COLUMNS - existing_columns

        if missing_columns:
            column_definitions = ", ".join(
                f"{column} {'BIGINT' if column == '_cdc_sequence' else 'BOOLEAN'}" for column in sorted(missing_columns)
            )

            spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({column_definitions})")

        spark.sql(
            f"""
            UPDATE {table}
            SET
                _cdc_sequence = COALESCE(_cdc_sequence, -1),
                _is_deleted = COALESCE(_is_deleted, false)
            WHERE
                _cdc_sequence IS NULL
                OR _is_deleted IS NULL
            """
        )

        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")

        print(f"CDC tracking and CDF enabled: {table}")


def validate_event_columns(events: DataFrame) -> None:
    """Ensure the CDC event DataFrame has the expected columns."""

    required_columns = {
        "entity",
        "operation",
        "event_sequence",
        "primary_key",
        "payload",
    }

    missing_columns = required_columns - set(events.columns)

    if missing_columns:
        raise ValueError(f"CDC event table is missing required columns: {sorted(missing_columns)}")


def apply_entity_changes(
    spark: SparkSession,
    events: DataFrame,
    catalog: str,
    schema: str,
    entity: str,
) -> None:
    """Validate and apply the latest CDC events to one Silver Delta table."""

    if entity not in ENTITY_PRIMARY_KEYS:
        raise ValueError(f"Unsupported CDC entity: {entity}")

    validate_event_columns(events)

    primary_key = ENTITY_PRIMARY_KEYS[entity]
    target_table = f"{catalog}.{schema}.silver_{entity}"

    if not spark.catalog.tableExists(target_table):
        raise ValueError(f"Target Silver table does not exist: {target_table}")

    target_schema = spark.table(target_table).schema

    field_types = {field.name: field.dataType for field in target_schema.fields}

    if primary_key not in field_types:
        raise ValueError(f"Primary key '{primary_key}' is missing from {target_table}")

    missing_cdc_columns = CDC_COLUMNS - set(field_types)

    if missing_cdc_columns:
        raise ValueError(
            f"CDC tracking columns are missing from {target_table}: "
            f"{sorted(missing_cdc_columns)}. "
            "Run prepare_silver_tables() first."
        )

    business_fields = [field.name for field in target_schema.fields if field.name not in SYSTEM_COLUMNS]

    payload_schema = StructType([field for field in target_schema.fields if field.name not in SYSTEM_COLUMNS])

    # ---------------------------------------------------------
    # 1. Select events for the requested entity and normalize
    #    the event fields.
    # ---------------------------------------------------------

    raw_events = (
        events.filter(F.col("entity") == entity)
        .withColumn(
            "_operation",
            F.upper(F.trim(F.col("operation").cast("string"))),
        )
        .withColumn(
            "_cdc_sequence",
            F.col("event_sequence").cast("long"),
        )
        .withColumn(
            "_event_key",
            F.trim(F.col("primary_key").cast("string")),
        )
        .withColumn(
            "_record",
            F.from_json(
                F.col("payload").cast("string"),
                payload_schema,
            ),
        )
    )

    # Extract the primary key from the parsed payload.
    raw_events = raw_events.withColumn(
        "_payload_key",
        F.col(f"_record.{primary_key}").cast("string"),
    )

    # ---------------------------------------------------------
    # 2. Validate operations, sequence numbers, keys and payloads.
    #
    # DELETE may have a null payload because a delete event
    # can identify a record using only its primary key.
    #
    # If a DELETE payload is supplied, it must still be valid.
    # ---------------------------------------------------------

    invalid_operation = F.col("_operation").isNull() | ~F.col("_operation").isin("INSERT", "UPDATE", "DELETE")

    invalid_sequence = F.col("_cdc_sequence").isNull() | (F.col("_cdc_sequence") <= 0)

    invalid_event_key = F.col("_event_key").isNull() | (F.col("_event_key") == "")

    invalid_non_delete_payload = (F.col("_operation") != "DELETE") & (
        F.col("payload").isNull()
        | F.col("_record").isNull()
        | F.col("_payload_key").isNull()
        | (F.col("_payload_key") != F.col("_event_key"))
    )

    invalid_delete_payload = (
        (F.col("_operation") == "DELETE")
        & F.col("payload").isNotNull()
        & (F.col("_record").isNull() | F.col("_payload_key").isNull() | (F.col("_payload_key") != F.col("_event_key")))
    )

    invalid_condition = (
        invalid_operation | invalid_sequence | invalid_event_key | invalid_non_delete_payload | invalid_delete_payload
    )

    invalid_count = raw_events.filter(invalid_condition).count()

    if invalid_count > 0:
        raise ValueError(
            f"Found {invalid_count} invalid CDC events for entity '{entity}'. Processing stopped before Delta MERGE."
        )

    valid_events = raw_events.filter(~invalid_condition)

    # ---------------------------------------------------------
    # 3. Generate an event fingerprint.
    #
    # Events with the same business key and sequence must
    # represent the same operation and payload.
    # ---------------------------------------------------------

    valid_events = valid_events.withColumn(
        "_event_fingerprint",
        F.sha2(
            F.to_json(
                F.struct(
                    F.col("_operation"),
                    F.col("payload"),
                )
            ),
            256,
        ),
    )

    conflicting_events = (
        valid_events.groupBy("_event_key", "_cdc_sequence")
        .agg(F.countDistinct("_event_fingerprint").alias("_variants"))
        .filter(F.col("_variants") > 1)
        .limit(1)
        .count()
    )

    if conflicting_events > 0:
        raise ValueError(
            f"Conflicting CDC events detected for entity '{entity}'. "
            "The same business key and event sequence contain "
            "different operations or payloads."
        )

    # ---------------------------------------------------------
    # 4. Parse valid events into business columns.
    #
    # For DELETE events with null payloads, business columns
    # will be null. The event key is restored below.
    # ---------------------------------------------------------

    parsed = valid_events.select(
        F.col("_operation"),
        F.col("_cdc_sequence"),
        F.col("_event_key"),
        F.col("_event_fingerprint"),
        "_record.*",
    )

    # ---------------------------------------------------------
    # 5. Select the latest event for each business key.
    #
    # Equal sequence numbers are allowed only when their
    # fingerprints are identical. The fingerprint therefore
    # provides a deterministic tie-breaker.
    # ---------------------------------------------------------

    window = Window.partitionBy("_event_key").orderBy(
        F.col("_cdc_sequence").desc(),
        F.col("_event_fingerprint").desc(),
    )

    latest_events = (
        parsed.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number", "_event_fingerprint")
    )

    # Restore the business key from the CDC event envelope.
    # This is especially important for DELETE events whose
    # payload is null.
    latest_events = latest_events.withColumn(
        primary_key,
        F.col("_event_key").cast(field_types[primary_key]),
    )

    # ---------------------------------------------------------
    # 6. Prepare the source DataFrame for Delta MERGE.
    # ---------------------------------------------------------

    source = latest_events.select(
        *[F.col(column) for column in business_fields],
        F.col("_cdc_sequence"),
        F.col("_operation"),
        (F.col("_operation") == "DELETE").alias("_is_deleted"),
    )

    # Use a unique temporary view name for each entity.
    source_view = f"cdc_source_{entity}"

    source.createOrReplaceTempView(source_view)

    # ---------------------------------------------------------
    # 7. Prepare Delta MERGE assignments.
    # ---------------------------------------------------------

    update_assignments = {column: f"source.`{column}`" for column in business_fields}

    update_assignments["_cdc_sequence"] = "source._cdc_sequence"
    update_assignments["_is_deleted"] = "false"

    delete_assignments = {
        "_cdc_sequence": "source._cdc_sequence",
        "_is_deleted": "true",
    }

    insert_values = {column: f"source.`{column}`" for column in business_fields}

    insert_values["_cdc_sequence"] = "source._cdc_sequence"
    insert_values["_is_deleted"] = "source._is_deleted"

    # ---------------------------------------------------------
    # 8. Apply the CDC changes.
    #
    # Only newer events can modify existing records.
    # DELETE events create tombstones for previously unseen keys.
    # ---------------------------------------------------------

    target = DeltaTable.forName(spark, target_table)

    (
        target.alias("target")
        .merge(
            spark.table(source_view).alias("source"),
            f"target.`{primary_key}` = source.`{primary_key}`",
        )
        .whenMatchedUpdate(
            condition=("source._operation = 'DELETE' AND source._cdc_sequence > target._cdc_sequence"),
            set=delete_assignments,
        )
        .whenMatchedUpdate(
            condition=("source._operation IN ('INSERT', 'UPDATE') AND source._cdc_sequence > target._cdc_sequence"),
            set=update_assignments,
        )
        .whenNotMatchedInsert(
            values=insert_values,
        )
        .execute()
    )

    print(f"Applied validated CDC events to {target_table}")


def apply_cdc_events(
    spark: SparkSession,
    catalog: str,
    schema: str,
) -> None:
    """Apply events from the Bronze CDC event table to Silver."""

    events_table = f"{catalog}.{schema}.bronze_cdc_events"

    if not spark.catalog.tableExists(events_table):
        print("No CDC event table found. Skipping CDC processing.")
        return

    events = spark.table(events_table)

    validate_event_columns(events)

    for entity in ENTITY_PRIMARY_KEYS:
        print(f"Processing CDC events for {entity}...")

        apply_entity_changes(
            spark=spark,
            events=events,
            catalog=catalog,
            schema=schema,
            entity=entity,
        )

    print("CDC processing completed.")


def get_silver_table_versions(
    spark: SparkSession,
    catalog: str,
    schema: str,
) -> dict[str, int]:
    """Capture the latest Delta version of each Silver table."""

    versions = {}

    for entity in ENTITY_PRIMARY_KEYS:
        table = f"{catalog}.{schema}.silver_{entity}"

        history = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1")

        row = history.select("version").first()

        if row is None:
            raise RuntimeError(f"Could not retrieve Delta version for {table}")

        version = int(row["version"])
        versions[entity] = version

        print(f"Starting version for {table}: {version}")

    return versions


def read_silver_cdf(
    spark: SparkSession,
    catalog: str,
    schema: str,
    starting_versions: dict[str, int],
) -> None:
    """Read and display changes created by CDC processing."""

    print("Reading Delta Change Data Feed...")

    for entity, primary_key in ENTITY_PRIMARY_KEYS.items():
        table = f"{catalog}.{schema}.silver_{entity}"

        if entity not in starting_versions:
            raise ValueError(f"Starting Delta version is missing for {entity}")

        starting_version = starting_versions[entity]

        ending_version = get_silver_table_versions(
            spark,
            catalog,
            schema,
        )[entity]

        if ending_version <= starting_version:
            print(f"No new Delta versions for {table}.")
            continue

        changes = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", starting_version + 1)
            .option("endingVersion", ending_version)
            .table(table)
        )

        print(f"CDF changes for {table}:")

        changes.groupBy("_change_type").count().show(truncate=False)

        changes.select(
            primary_key,
            "_change_type",
            "_commit_version",
            "_commit_timestamp",
        ).show(truncate=False)

    print("CDF reading and validation completed.")
