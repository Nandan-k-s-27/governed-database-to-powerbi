"""Phase 7-10 tests: DuckDB, incremental merge, AI spec validation, SCD 0/1/2, late arrivals, forecasting, PBIP/TMDL."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from src.cdc import CDCEvent, make_event_id
from src.config import PlatformSettings
from src.config.control_plane import ControlPlaneDB
from src.modeling import (
    AIDataUnderstandingAgent,
    ColumnProfile,
    DemandForecaster,
    DimensionGenerator,
    DimensionSpec,
    FactSpec,
    RelationshipSpec,
    SCDManager,
    SanitizedDatasetContext,
    SanitizedTableProfile,
    StarSchemaSpec,
    StarSchemaSpecValidator,
    UNKNOWN_SK,
)
from src.powerbi import PBIPGenerator
from src.processing import DuckDBEngine, IncrementalMergeEngine, PolarsEngine
from src.storage import ParquetWriter
from src.warehouse import IncrementalWarehouseTransformer


def test_duckdb_read_only_and_incremental_merge_composite_pk(tmp_path: Path) -> None:
    paths = PlatformSettings(storage_root=tmp_path).tenant_paths("t_proc")
    paths.ensure_dirs()
    merge = IncrementalMergeEngine(paths)

    merge.publish_initial_snapshot(
        "order_items",
        [
            {"order_id": 1, "line_num": 1, "qty": 2, "amount": 40.0},
            {"order_id": 1, "line_num": 2, "qty": 1, "amount": 15.0},
        ],
        batch_id="init1", primary_keys=["order_id", "line_num"], snapshot_position="5",
    )

    # Apply out-of-order late event (pos=3 < 5 -> ignored!), UPDATE (pos=6), INSERT (pos=7), DELETE (pos=8)
    events = [
        CDCEvent(
            event_id=make_event_id(tenant_id="t_proc", connection_id="c", table_id="t", source_position="3", operation="UPDATE", primary_key={"order_id": 1, "line_num": 1}),
            tenant_id="t_proc", database_id="d", connection_id="c", table_name="order_items", table_id="t",
            primary_key={"order_id": 1, "line_num": 1}, operation="UPDATE",
            after_image={"order_id": 1, "line_num": 1, "qty": 999, "amount": 9999.0},
            source_position="3", event_timestamp="2026-01-01T00:00:00Z",
        ),
        CDCEvent(
            event_id=make_event_id(tenant_id="t_proc", connection_id="c", table_id="t", source_position="6", operation="UPDATE", primary_key={"order_id": 1, "line_num": 1}),
            tenant_id="t_proc", database_id="d", connection_id="c", table_name="order_items", table_id="t",
            primary_key={"order_id": 1, "line_num": 1}, operation="UPDATE",
            after_image={"order_id": 1, "line_num": 1, "qty": 5, "amount": 100.0},
            source_position="6", event_timestamp="2026-01-02T00:00:00Z",
        ),
        CDCEvent(
            event_id=make_event_id(tenant_id="t_proc", connection_id="c", table_id="t", source_position="7", operation="INSERT", primary_key={"order_id": 2, "line_num": 1}),
            tenant_id="t_proc", database_id="d", connection_id="c", table_name="order_items", table_id="t",
            primary_key={"order_id": 2, "line_num": 1}, operation="INSERT",
            after_image={"order_id": 2, "line_num": 1, "qty": 3, "amount": 60.0},
            source_position="7", event_timestamp="2026-01-03T00:00:00Z",
        ),
        CDCEvent(
            event_id=make_event_id(tenant_id="t_proc", connection_id="c", table_id="t", source_position="8", operation="DELETE", primary_key={"order_id": 1, "line_num": 2}),
            tenant_id="t_proc", database_id="d", connection_id="c", table_name="order_items", table_id="t",
            primary_key={"order_id": 1, "line_num": 2}, operation="DELETE",
            before_image={"order_id": 1, "line_num": 2, "qty": 1, "amount": 15.0},
            source_position="8", event_timestamp="2026-01-04T00:00:00Z",
        ),
    ]
    res = merge.apply_cdc_events(
        "order_items", events, batch_id="cdc1", primary_keys=["order_id", "line_num"], soft_delete=False
    )
    assert res.late_events_ignored == 1
    assert res.inserts_applied == 1
    assert res.updates_applied == 1
    assert res.deletes_applied == 1
    assert res.rows_after == 2

    ddb = DuckDBEngine(paths)
    df, stats = ddb.query_parquet_polars(
        "SELECT SUM(amount) AS total_amt FROM items",
        views={"items": paths.processed_table_dir("order_items")},
    )
    assert float(df["total_amt"][0]) == 160.0
    assert stats.read_only is True

    # Write statement blocked in read-only AI analytical mode
    with pytest.raises(PermissionError):
        ddb.query_parquet_arrow("DROP TABLE items", views={"items": paths.processed_table_dir("order_items")})

    # Polars profiler produces stats without pandas hop
    prof = PolarsEngine.profile_dataframe(df)
    assert prof["row_count"] == 1


def test_scd_type_0_1_2_late_arriving_dims_and_incremental_star_schema(tmp_path: Path) -> None:
    paths = PlatformSettings(storage_root=tmp_path).tenant_paths("t_wh")
    cp = ControlPlaneDB.for_tenant(paths)
    wh = IncrementalWarehouseTransformer(paths, cp)

    spec = StarSchemaSpec(
        tenant_id="t_wh",
        business_domain="retail_ecommerce",
        dimensions=[
            DimensionSpec(
                name="DimCustomer", source_table="customers", surrogate_key="customer_sk",
                natural_keys=["customer_id"], attributes=["city", "nickname", "signup_channel"],
                scd_type=2, scd2_tracked_columns=["city"], scd0_immutable_columns=["signup_channel"],
            ),
            DimensionSpec(
                name="DimProduct", source_table="products", surrogate_key="product_sk",
                natural_keys=["product_id"], attributes=["product_name", "category"],
                scd_type=1,
            ),
            DimensionSpec(
                name="DimDate", source_table="__generated__", surrogate_key="date_sk",
                natural_keys=["date_iso"], attributes=["date_iso", "year", "quarter", "month_number", "month_name", "year_month"],
                scd_type=0,
            ),
        ],
        facts=[
            FactSpec(
                name="FactOrder", source_table="orders",
                grain_description="One row per order_id",
                natural_keys=["order_id"],
                foreign_keys={"customer_id": "DimCustomer", "product_id": "DimProduct"},
                date_column="order_date", numeric_columns=["amount"],
                incremental_refresh_date_col="order_date",
                measures=[],
            )
        ],
        relationships=[
            RelationshipSpec(from_table="FactOrder", from_column="customer_sk", to_table="DimCustomer", to_column="customer_sk"),
            RelationshipSpec(from_table="FactOrder", from_column="product_sk", to_table="DimProduct", to_column="product_sk"),
            RelationshipSpec(from_table="FactOrder", from_column="date_sk", to_table="DimDate", to_column="date_sk"),
        ],
    )

    # Initial warehouse build (v1)
    r1 = wh.apply_source_deltas(spec, {
        "customers": [{"customer_id": 1, "city": "Bengaluru", "nickname": "Ali", "signup_channel": "Web", "_cdc_event_ts": "2026-01-01T00:00:00+00:00"}],
        "products": [{"product_id": 10, "product_name": "Widget", "category": "Tools"}],
        "orders": [{"order_id": 100, "customer_id": 1, "product_id": 10, "order_date": "2026-01-15", "amount": 200.0}],
    }, full_rebuild=True)
    assert r1.ri_valid is True
    v1_fact = wh.publisher.load_current_table("FactOrder").to_dicts()[0]
    old_cust_sk = v1_fact["customer_sk"]

    # Incremental update: non-tracked 'nickname' changes + immutable 'signup_channel' attempted change -> NO new SCD2 version!
    r2 = wh.apply_source_deltas(spec, {
        "customers": [{"customer_id": 1, "city": "Bengaluru", "nickname": "Alice", "signup_channel": "HACKED", "_cdc_event_ts": "2026-02-01T00:00:00+00:00"}],
    })
    assert r2.scd2_new_versions == 0
    assert "DimProduct" in r2.unchanged_tables
    assert "FactOrder" in r2.unchanged_tables  # untouched tables NOT rebuilt!
    c_v2 = wh.publisher.load_current_table("DimCustomer").filter(pl.col("customer_id") == 1).to_dicts()
    assert len(c_v2) == 1
    assert c_v2[0]["nickname"] == "Alice"
    assert c_v2[0]["signup_channel"] == "Web"  # SCD0 preserved!

    # Tracked 'city' changes -> SCD2 closes old row, creates version 2!
    r3 = wh.apply_source_deltas(spec, {
        "customers": [{"customer_id": 1, "city": "Mumbai", "nickname": "Alice", "signup_channel": "Web", "_cdc_event_ts": "2026-03-01T00:00:00+00:00"}],
    })
    assert r3.scd2_new_versions == 1
    c_v3 = wh.publisher.load_current_table("DimCustomer").filter(pl.col("customer_id") == 1).sort("version_number").to_dicts()
    assert len(c_v3) == 2
    assert c_v3[0]["is_current"] is False and c_v3[0]["city"] == "Bengaluru"
    assert c_v3[1]["is_current"] is True and c_v3[1]["city"] == "Mumbai"

    # Historical FactOrder 100 STILL points to old Bengaluru SK!
    f_after = wh.publisher.load_current_table("FactOrder").filter(pl.col("order_id") == 100).to_dicts()[0]
    assert f_after["customer_sk"] == old_cust_sk

    # Late-arriving fact (timestamp Feb 15 -> resolves to v1 Bengaluru SK!)
    # AND late-arriving dimension (order references customer_id=99 not yet arrived -> inferred member created!)
    r4 = wh.apply_source_deltas(spec, {
        "orders": [
            {"order_id": 101, "customer_id": 1, "product_id": 10, "order_date": "2026-02-15", "amount": 50.0},
            {"order_id": 102, "customer_id": 99, "product_id": 10, "order_date": "2026-03-10", "amount": 75.0},
        ],
    })
    assert r4.inferred_dims_created == 1
    assert r4.ri_valid is True
    f101 = wh.publisher.load_current_table("FactOrder").filter(pl.col("order_id") == 101).to_dicts()[0]
    assert f101["customer_sk"] == old_cust_sk  # point-in-time SCD2 resolution!

    # Real customer 99 arrives later -> inferred member upgraded cleanly!
    wh.apply_source_deltas(spec, {
        "customers": [{"customer_id": 99, "city": "Chennai", "nickname": "New", "signup_channel": "Store", "_cdc_event_ts": "2026-03-12T00:00:00+00:00"}],
    })
    c99 = wh.publisher.load_current_table("DimCustomer").filter(pl.col("customer_id") == 99).to_dicts()
    assert len(c99) == 1 and c99[0]["city"] == "Chennai" and c99[0]["_is_inferred"] is False


def test_ai_validator_rejects_inverted_relationships_and_generates_valid_pbip(tmp_path: Path) -> None:
    ctx = SanitizedDatasetContext(
        tenant_id="t_bi",
        tables=[
            SanitizedTableProfile(
                table_name="customers", table_id="c::customers", row_count=5, primary_keys=["customer_id"],
                columns=[
                    ColumnProfile(name="customer_id", dtype="Int64", is_primary_key=True),
                    ColumnProfile(name="city", dtype="Utf8"),
                ],
            ),
            SanitizedTableProfile(
                table_name="orders", table_id="c::orders", row_count=10, primary_keys=["order_id"],
                columns=[
                    ColumnProfile(name="order_id", dtype="Int64", is_primary_key=True),
                    ColumnProfile(name="customer_id", dtype="Int64", is_foreign_key=True, fk_target="main.customers.customer_id"),
                    ColumnProfile(name="order_date", dtype="Utf8"),
                    ColumnProfile(name="total_amount", dtype="Float64"),
                ],
            ),
        ],
    )
    agent = AIDataUnderstandingAgent()
    spec = agent.design_star_schema(ctx)
    assert spec.business_domain == "retail_ecommerce"
    assert StarSchemaSpecValidator().validate(spec, ctx).valid is True

    # Reject inverted relationship (Dim -> Fact fan-out)
    bad = spec.model_copy(deep=True)
    bad.relationships = [
        RelationshipSpec(from_table="DimCustomer", from_column="customer_sk", to_table="FactOrder", to_column="customer_sk")
    ]
    bad_val = StarSchemaSpecValidator().validate(bad, ctx)
    assert bad_val.valid is False
    assert any("Inverted relationship" in e for e in bad_val.errors)

    # Build warehouse + PBIP + validate incremental refresh parameters & PBIR JSON
    paths = PlatformSettings(storage_root=tmp_path).tenant_paths("t_bi")
    cp = ControlPlaneDB.for_tenant(paths)
    wh = IncrementalWarehouseTransformer(paths, cp)
    wh.apply_source_deltas(spec, {
        "customers": [{"customer_id": 1, "city": "Bengaluru"}],
        "orders": [
            {"order_id": 1, "customer_id": 1, "order_date": "2026-01-10", "total_amount": 100.0},
            {"order_id": 2, "customer_id": 1, "order_date": "2026-02-10", "total_amount": 150.0},
            {"order_id": 3, "customer_id": 1, "order_date": "2026-03-10", "total_amount": 210.0},
        ],
    }, full_rebuild=True)

    pbip_res = PBIPGenerator(paths, cp).generate(spec, project_name="RetailBI")
    assert pbip_res.validation.valid is True
    assert pbip_res.validation.incremental_refresh_configured is True
    assert pbip_res.validation.relationships_count == 2
    assert pbip_res.validation.measures_count >= 3
    assert pbip_res.validation.pages_count >= 2
    assert (Path(pbip_res.output_dir) / "POWERBI_DESKTOP_GUIDE.md").exists()

    # Demand forecast reflects rising actual trend
    fc = DemandForecaster().forecast(
        wh.publisher.load_current_table("FactOrder"),
        date_column="order_date", value_column="total_amount", horizon=3,
    )
    assert fc.trend_slope > 0
    assert len(fc.series) == 6
