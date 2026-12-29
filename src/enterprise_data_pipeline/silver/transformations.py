from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.window import Window

PRIMARY_KEYS = {
    "customers": "customer_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "products": "product_id",
}

CDC_COLUMNS = {
    "_cdc_sequence",
    "_is_deleted",
}


def clean_strings(df: DataFrame) -> DataFrame:
    """Trim string columns and convert empty strings to NULL."""
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            column = F.trim(F.col(field.name))
            df = df.withColumn(
                field.name,
                F.when(F.length(column) == 0, None).otherwise(column),
            )
    return df


def read_bronze(spark: SparkSession, catalog: str, schema: str, entity: str) -> DataFrame:
    table = f"{catalog}.{schema}.bronze_{entity}"
    return clean_strings(spark.table(table))


def write_silver(
    df: DataFrame,
    spark: SparkSession,
    catalog: str,
    schema: str,
    entity: str,
) -> None:
    """
    Write Silver data incrementally.

    Creates the Silver table on the first run.
    Uses Delta MERGE on subsequent runs.
    Preserves CDC sequence metadata on existing records.
    """

    if entity not in PRIMARY_KEYS:
        raise ValueError(f"Unsupported entity: {entity}")

    primary_key = PRIMARY_KEYS[entity]
    table = f"{catalog}.{schema}.silver_{entity}"

    if primary_key not in df.columns:
        raise ValueError(f"Primary key '{primary_key}' missing from {entity} data")

    # Reject records without a business key.
    df = df.filter(F.col(primary_key).isNotNull())

    # Create a deterministic tie-breaker for duplicate keys.
    hash_columns = sorted(df.columns)

    df = df.withColumn(
        "_dedupe_hash",
        F.sha2(
            F.to_json(F.struct(*[F.col(column) for column in hash_columns])),
            256,
        ),
    )

    # Prefer the latest ingested record for each business key.
    ordering = [F.col("_ingestion_timestamp").desc_nulls_last()]

    if "_source_file" in df.columns:
        ordering.append(F.col("_source_file").desc_nulls_last())

    ordering.append(F.col("_dedupe_hash").desc())

    window = Window.partitionBy(primary_key).orderBy(*ordering)

    df = (
        df.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number", "_dedupe_hash")
    )

    # First execution: create the Silver table.
    if not spark.catalog.tableExists(table):
        (df.write.format("delta").mode("overwrite").saveAsTable(table))

        print(f"Created Silver table: {table}")
        return

    # Existing table: prepare source data for MERGE.
    target_df = spark.table(table)
    target_fields = target_df.schema.fields
    target_columns = set(target_df.columns)

    source_df = df

    # Add CDC defaults for newly inserted records.
    if "_cdc_sequence" in target_columns:
        source_df = source_df.withColumn(
            "_cdc_sequence",
            F.lit(-1).cast("long"),
        )

    if "_is_deleted" in target_columns:
        source_df = source_df.withColumn(
            "_is_deleted",
            F.lit(False),
        )

    # Match the target schema for INSERT operations.
    for field in target_fields:
        if field.name not in source_df.columns:
            source_df = source_df.withColumn(
                field.name,
                F.lit(None).cast(field.dataType),
            )

    # Update only fields supplied by the Bronze source.
    update_columns = [
        column
        for column in df.columns
        if column != primary_key and column in target_columns and column not in CDC_COLUMNS
    ]

    update_assignments = {column: f"source.`{column}`" for column in update_columns}

    # A newer source record represents an active source record.
    if "_is_deleted" in target_columns:
        update_assignments["_is_deleted"] = "false"

    # Preserve _cdc_sequence on matched records.
    insert_values = {
        field.name: (f"source.`{field.name}`" if field.name in source_df.columns else "NULL") for field in target_fields
    }

    # Only update when the source ingestion is newer.
    merge_condition = "source._ingestion_timestamp > target._ingestion_timestamp"

    target = DeltaTable.forName(spark, table)

    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            f"target.`{primary_key}` = source.`{primary_key}`",
        )
        .whenMatchedUpdate(
            condition=merge_condition,
            set=update_assignments,
        )
        .whenNotMatchedInsert(
            values=insert_values,
        )
        .execute()
    )

    print(f"Incremental Silver MERGE completed: {table}")


def transform_customers(spark: SparkSession, catalog: str, schema: str) -> None:
    df = read_bronze(spark, catalog, schema, "customers")

    df = df.withColumn("signup_date", F.to_date("signup_date", "dd/MM/yyyy")).filter(F.col("customer_id").isNotNull())

    write_silver(df, spark, catalog, schema, "customers")


def transform_orders(spark: SparkSession, catalog: str, schema: str) -> None:
    df = read_bronze(spark, catalog, schema, "orders")

    df = df.withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd")).filter(F.col("order_id").isNotNull())

    write_silver(df, spark, catalog, schema, "orders")


def transform_order_items(spark: SparkSession, catalog: str, schema: str) -> None:
    df = read_bronze(spark, catalog, schema, "order_items")

    df = (
        df.withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
        .filter(F.col("order_item_id").isNotNull())
    )

    write_silver(df, spark, catalog, schema, "order_items")


def transform_products(spark: SparkSession, catalog: str, schema: str) -> None:
    df = read_bronze(spark, catalog, schema, "products")

    df = df.withColumn("price", F.col("price").cast("decimal(10,2)")).filter(F.col("product_id").isNotNull())

    write_silver(df, spark, catalog, schema, "products")


def transform_all(spark: SparkSession, catalog: str, schema: str) -> None:
    transformations = (
        ("customers", transform_customers),
        ("orders", transform_orders),
        ("order_items", transform_order_items),
        ("products", transform_products),
    )

    for entity, transform in transformations:
        print(f"Starting Silver transformation: {entity}")
        transform(spark, catalog, schema)
        print(f"Completed Silver transformation: {entity}")

    print("All Silver transformations completed successfully.")


def bootstrap_silver_tables(
    spark: SparkSession,
    catalog: str,
    schema: str,
) -> None:
    """Create Silver tables only when they do not already exist."""

    transformations = (
        ("customers", transform_customers),
        ("orders", transform_orders),
        ("order_items", transform_order_items),
        ("products", transform_products),
    )

    for entity, transform in transformations:
        table = f"{catalog}.{schema}.silver_{entity}"

        if spark.catalog.tableExists(table):
            print(f"Silver table already exists. Skipping bootstrap: {table}")
            continue

        print(f"Silver table missing. Bootstrapping: {table}")
        transform(spark, catalog, schema)

    print("Silver bootstrap completed.")
