"""Configurable Data Pipeline Component.

This component demonstrates runtime-configurable parameters including:
- Date ranges for processing windows
- Environment settings for connections
- Processing options like batch sizes, filters, and output formats

The YAML configuration sets DEFAULT values (including environment variables).
These can be overridden at RUNTIME via the Dagster UI Launchpad.
"""

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Optional

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    AutomationCondition,
    Config,
    Definitions,
    EnvVar,
    RunConfig,
    asset,
    define_asset_job,
)
from dagster.components import (
    Component,
    ComponentLoadContext,
    Resolvable,
    ResolvedAssetSpec,
)
from pydantic import Field


class OutputFormat(str, Enum):
    """Supported output formats for data export."""
    JSON = "json"
    PARQUET = "parquet"
    CSV = "csv"


class Environment(str, Enum):
    """Target environment for data processing."""
    DEV = "dev"
    STAGING = "staging"
    PROD = "prod"


def _get_enum_value(val, default: str) -> str:
    """Safely get the value from an enum or string."""
    if val is None:
        return default
    if isinstance(val, Enum):
        return val.value
    return str(val)


# =============================================================================
# COMPONENT DEFINITION-TIME CONFIG (set in YAML, supports env vars)
# =============================================================================

@dataclass
class DateRangeConfig(Resolvable):
    """Date range configuration (YAML defaults, supports env vars)."""
    start_date: str = "2024-01-01"
    end_date: str = "2024-12-31"
    include_today: bool = False


@dataclass
class EnvironmentConfig(Resolvable):
    """Environment configuration (YAML defaults, supports env vars).

    Example YAML with env vars:
        environment:
          environment: ${PIPELINE_ENV:dev}
          api_endpoint: ${API_ENDPOINT:https://api.example.com/v1}
          database_connection: ${DATABASE_URL:postgresql://localhost:5432/demo}
    """
    environment: str = "dev"
    api_endpoint: str = "https://api.example.com/v1"
    database_connection: str = "postgresql://localhost:5432/demo"
    enable_ssl: bool = True


@dataclass
class ProcessingConfig(Resolvable):
    """Processing options (YAML defaults, supports env vars)."""
    batch_size: int = 1000
    max_retries: int = 3
    filter_expression: str = ""
    output_format: str = "parquet"
    enable_deduplication: bool = True
    compression: str = "snappy"
    run_ids: list[int] = None  # e.g., [1, 2] in YAML, override to [1, 2, 3] at runtime

    def __post_init__(self):
        if self.run_ids is None:
            object.__setattr__(self, 'run_ids', [1])


def create_runtime_config_class(
    default_demo_mode: bool,
    default_date_range: DateRangeConfig,
    default_environment: EnvironmentConfig,
    default_processing: ProcessingConfig,
):
    """Factory function to create a Config class with YAML defaults.

    This allows the Launchpad to show the actual default values from
    the YAML configuration, including resolved environment variables.
    """

    class DateRangeRuntimeConfig(Config):
        """Runtime-configurable date range (defaults from YAML)."""
        start_date: str = Field(default=default_date_range.start_date, description="Start date (YYYY-MM-DD)")
        end_date: str = Field(default=default_date_range.end_date, description="End date (YYYY-MM-DD)")
        include_today: bool = Field(default=default_date_range.include_today, description="Include today's data")

    class EnvironmentRuntimeConfig(Config):
        """Runtime-configurable environment (defaults from YAML/env vars)."""
        environment: str = Field(default=default_environment.environment, description="Environment: dev, staging, prod")
        api_endpoint: str = Field(default=default_environment.api_endpoint, description="API endpoint URL")
        database_connection: str = Field(default=default_environment.database_connection, description="Database connection string")
        enable_ssl: bool = Field(default=default_environment.enable_ssl, description="Enable SSL for connections")

    class ProcessingRuntimeConfig(Config):
        """Runtime-configurable processing options (defaults from YAML)."""
        batch_size: int = Field(default=default_processing.batch_size, description="Records per batch")
        max_retries: int = Field(default=default_processing.max_retries, description="Max retry attempts")
        filter_expression: str = Field(default=default_processing.filter_expression, description="SQL-like filter expression")
        output_format: str = Field(default=default_processing.output_format, description="Output format: json, parquet, csv")
        enable_deduplication: bool = Field(default=default_processing.enable_deduplication, description="Remove duplicate records")
        compression: str = Field(default=default_processing.compression, description="Compression: snappy, gzip, none")
        run_ids: list[int] = Field(default=default_processing.run_ids, description="List of run IDs to process, e.g. [1, 2, 3]")

    class PipelineRuntimeConfig(Config):
        """Combined runtime config - all values editable in Launchpad.

        Default values come from the component's YAML configuration,
        including any environment variables that were resolved.
        """
        demo_mode: bool = Field(default=default_demo_mode, description="Use synthetic demo data (true) or real connections (false)")
        date_range: DateRangeRuntimeConfig = Field(default_factory=DateRangeRuntimeConfig)
        environment: EnvironmentRuntimeConfig = Field(default_factory=EnvironmentRuntimeConfig)
        processing: ProcessingRuntimeConfig = Field(default_factory=ProcessingRuntimeConfig)

    return PipelineRuntimeConfig


@dataclass
class ConfigurableDataPipelineComponent(Component, Resolvable):
    """A configurable data pipeline component with RUNTIME parameters.

    Configuration flows:
    1. YAML sets DEFAULT values (can include env vars like ${API_ENDPOINT})
    2. Dagster resolves env vars at load time
    3. User can OVERRIDE any value in the Launchpad before running

    Example YAML with environment variables:
    ```yaml
    type: configurable_pipeline.components.ConfigurableDataPipelineComponent
    attributes:
      pipeline_name: sales
      demo_mode: ${DEMO_MODE:true}  # Default to true if not set

      date_range:
        start_date: ${START_DATE:2024-01-01}
        end_date: ${END_DATE:2024-06-30}

      environment:
        environment: ${PIPELINE_ENV:dev}
        api_endpoint: ${SALES_API_ENDPOINT:https://api.sales.example.com/v2}
        database_connection: ${DATABASE_URL:postgresql://localhost:5432/sales}
        enable_ssl: true

      processing:
        batch_size: ${BATCH_SIZE:5000}
        output_format: ${OUTPUT_FORMAT:parquet}
        compression: snappy
    ```
    """

    pipeline_name: str
    demo_mode: bool = True
    date_range: DateRangeConfig = None
    environment: EnvironmentConfig = None
    processing: ProcessingConfig = None

    def __post_init__(self):
        if self.date_range is None:
            object.__setattr__(self, 'date_range', DateRangeConfig())
        if self.environment is None:
            object.__setattr__(self, 'environment', EnvironmentConfig())
        if self.processing is None:
            object.__setattr__(self, 'processing', ProcessingConfig())

    def _generate_demo_data(self, asset_name: str, config) -> dict[str, Any]:
        """Generate synthetic demo data based on asset type."""
        import random

        if "raw" in asset_name:
            return {
                "records": [
                    {
                        "id": i,
                        "timestamp": f"{config.date_range.start_date}T{random.randint(0,23):02d}:00:00Z",
                        "value": round(random.uniform(100, 10000), 2),
                        "category": random.choice(["A", "B", "C"]),
                    }
                    for i in range(100)
                ],
                "metadata": {
                    "source": "demo_generator",
                    "pipeline": self.pipeline_name,
                    "batch_size": config.processing.batch_size,
                    "run_ids": config.processing.run_ids,
                },
            }
        elif "cleaned" in asset_name:
            return {
                "records": [
                    {"id": i, "value": round(random.uniform(100, 10000), 2), "is_valid": True}
                    for i in range(95)
                ],
                "stats": {"total": 100, "valid": 95, "invalid": 5},
            }
        elif "aggregated" in asset_name:
            return {
                "daily_totals": [
                    {"date": f"2024-01-{i:02d}", "total": round(random.uniform(5000, 50000), 2)}
                    for i in range(1, 31)
                ],
                "summary": {"avg_daily": 25000.0, "trend": "increasing"},
            }
        elif "enriched" in asset_name:
            return {
                "records": [
                    {
                        "id": i,
                        "value": round(random.uniform(100, 10000), 2),
                        "category": random.choice(["A", "B", "C"]),
                        "risk_score": round(random.uniform(0, 1), 3),
                        "segment": random.choice(["high_value", "medium_value", "low_value"]),
                    }
                    for i in range(95)
                ]
            }
        else:  # export
            return {
                "exported_records": 95,
                "format": config.processing.output_format,
                "compression": config.processing.compression,
                "destination": f"s3://bucket/{self.pipeline_name}/output.{config.processing.output_format}",
            }

    def _fetch_real_data(self, asset_name: str, config, context: AssetExecutionContext) -> dict[str, Any]:
        """Fetch real data from configured sources (production mode)."""
        context.log.info(
            f"Fetching real data from {config.environment.api_endpoint} "
            f"for date range {config.date_range.start_date} to {config.date_range.end_date}"
        )
        context.log.info(f"Environment: {config.environment.environment}")
        context.log.info(f"SSL enabled: {config.environment.enable_ssl}")

        return {
            "status": "production_mode",
            "api_endpoint": config.environment.api_endpoint,
            "date_range": {
                "start": config.date_range.start_date,
                "end": config.date_range.end_date,
            },
            "config": {
                "batch_size": config.processing.batch_size,
                "retries": config.processing.max_retries,
                "filter": config.processing.filter_expression,
            },
        }

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build Dagster definitions with YAML defaults in runtime config."""
        component = self

        # Create Config class with defaults from YAML (including resolved env vars)
        PipelineRuntimeConfig = create_runtime_config_class(
            default_demo_mode=component.demo_mode,
            default_date_range=component.date_range,
            default_environment=component.environment,
            default_processing=component.processing,
        )

        @asset(
            key=AssetKey(["raw", f"{component.pipeline_name}_ingested"]),
            metadata={
                "pipeline": component.pipeline_name,
                "stage": "ingestion",
                "default_demo_mode": str(component.demo_mode),
                "default_api_endpoint": component.environment.api_endpoint,
            },
        )
        def raw_data_ingestion(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Ingest raw data from configured source.

            Runtime config (editable in Launchpad):
            - demo_mode: Use synthetic data or real connections
            - date_range.start_date / end_date: Processing window
            - processing.batch_size: Records per batch

            Defaults come from YAML config (can include env vars).
            """
            context.log.info(f"=== Pipeline: {component.pipeline_name} ===")
            context.log.info(f"Demo mode: {config.demo_mode}")
            context.log.info(f"Date range: {config.date_range.start_date} to {config.date_range.end_date}")
            context.log.info(f"Batch size: {config.processing.batch_size}")
            context.log.info(f"Run IDs: {config.processing.run_ids}")
            context.log.info(f"API endpoint: {config.environment.api_endpoint}")

            if config.demo_mode:
                context.log.info("Running in DEMO MODE - generating synthetic data")
                return component._generate_demo_data("raw", config)
            else:
                return component._fetch_real_data("raw", config, context)

        @asset(
            key=AssetKey(["processed", f"{component.pipeline_name}_cleaned"]),
            deps=[AssetKey(["raw", f"{component.pipeline_name}_ingested"])],
            metadata={"pipeline": component.pipeline_name, "stage": "cleaning"},
        )
        def cleaned_data(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Clean and validate the ingested data."""
            context.log.info(f"Cleaning data for pipeline: {component.pipeline_name}")
            context.log.info(f"Deduplication: {config.processing.enable_deduplication}")
            if config.processing.filter_expression:
                context.log.info(f"Applying filter: {config.processing.filter_expression}")

            if config.demo_mode:
                return component._generate_demo_data("cleaned", config)
            else:
                return component._fetch_real_data("cleaned", config, context)

        @asset(
            key=AssetKey(["processed", f"{component.pipeline_name}_aggregated"]),
            deps=[AssetKey(["processed", f"{component.pipeline_name}_cleaned"])],
            metadata={"pipeline": component.pipeline_name, "stage": "aggregation"},
        )
        def aggregated_data(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Aggregate cleaned data by time periods."""
            context.log.info(f"Aggregating data for pipeline: {component.pipeline_name}")
            context.log.info(f"Window: {config.date_range.start_date} to {config.date_range.end_date}")

            if config.demo_mode:
                return component._generate_demo_data("aggregated", config)
            else:
                return component._fetch_real_data("aggregated", config, context)

        @asset(
            key=AssetKey(["enriched", f"{component.pipeline_name}_enriched"]),
            deps=[AssetKey(["processed", f"{component.pipeline_name}_aggregated"])],
            metadata={"pipeline": component.pipeline_name, "stage": "enrichment"},
        )
        def enriched_data(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Enrich aggregated data with external information."""
            context.log.info(f"Enriching data for pipeline: {component.pipeline_name}")
            context.log.info(f"Environment: {config.environment.environment}")
            context.log.info(f"API endpoint: {config.environment.api_endpoint}")

            if config.demo_mode:
                return component._generate_demo_data("enriched", config)
            else:
                return component._fetch_real_data("enriched", config, context)

        @asset(
            key=AssetKey(["export", f"{component.pipeline_name}_output"]),
            deps=[AssetKey(["enriched", f"{component.pipeline_name}_enriched"])],
            metadata={"pipeline": component.pipeline_name, "stage": "export"},
        )
        def exported_data(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Export enriched data in the configured format."""
            context.log.info(f"Exporting data for pipeline: {component.pipeline_name}")
            context.log.info(f"Output format: {config.processing.output_format}")
            context.log.info(f"Compression: {config.processing.compression}")

            if config.demo_mode:
                return component._generate_demo_data("export", config)
            else:
                return component._fetch_real_data("export", config, context)

        return Definitions(assets=[
            raw_data_ingestion,
            cleaned_data,
            aggregated_data,
            enriched_data,
            exported_data,
        ])
