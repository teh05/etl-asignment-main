"""Build ONE integrated dataset from the AdventureWorks OLTP flat files.

Purpose (Assignment deliverable "dataset used"): combine the 3 business processes
(Production, Export Shipment, Purchasing) into a single denormalised, event-style
file so the source looks like one consolidated operational data extract.
The ETL pipeline later re-splits it into conformed star schemas.

Usage:  python etl/build_integrated_dataset.py
Output: data/integrated/aw_manufacturing_ops_integrated.{csv,parquet}
        data/integrated/dq_profile_integrated.json
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw" / "adventureworks"
OUT = ROOT / "data" / "integrated"

TABLES = {
    # file stem: schema-qualified name in instawdb.sql
    "WorkOrder": "Production].[WorkOrder",
    "WorkOrderRouting": "Production].[WorkOrderRouting",
    "ScrapReason": "Production].[ScrapReason",
    "Location": "Production].[Location",
    "Product": "Production].[Product",
    "ProductSubcategory": "Production].[ProductSubcategory",
    "ProductCategory": "Production].[ProductCategory",
    "PurchaseOrderHeader": "Purchasing].[PurchaseOrderHeader",
    "PurchaseOrderDetail": "Purchasing].[PurchaseOrderDetail",
    "Vendor": "Purchasing].[Vendor",
    "ProductVendor": "Purchasing].[ProductVendor",
    "ShipMethod": "Purchasing].[ShipMethod",
    "SalesOrderHeader": "Sales].[SalesOrderHeader",
    "SalesOrderDetail": "Sales].[SalesOrderDetail",
    "SalesTerritory": "Sales].[SalesTerritory",
}


def column_names(ddl: str, qualified: str) -> list[str]:
    """Parse column names (incl. computed columns) from CREATE TABLE in instawdb.sql."""
    m = re.search(r"CREATE TABLE \[" + re.escape(qualified) + r"\]\((.*?)\n\)", ddl, re.S)
    if not m:
        raise ValueError(f"DDL not found for {qualified}")
    cols = []
    for line in m.group(1).splitlines():
        line = line.strip()
        cm = re.match(r"\[(\w+)\]\s", line)
        if cm and not line.upper().startswith("CONSTRAINT"):
            cols.append(cm.group(1))
    return cols


def load(stem: str, ddl: str) -> pd.DataFrame:
    cols = column_names(ddl, TABLES[stem])
    df = pd.read_csv(RAW / f"{stem}.csv", sep="\t", header=None, dtype=str,
                     keep_default_na=False, na_values=[""], quoting=3, encoding="utf-8")
    if df.shape[1] != len(cols):
        raise ValueError(f"{stem}: {df.shape[1]} fields vs {len(cols)} DDL columns")
    df.columns = cols
    return df


def main() -> None:
    ddl = (RAW / "instawdb.sql").read_text(encoding="utf-8-sig", errors="ignore")
    t = {s: load(s, ddl) for s in TABLES}

    # ---- shared product context -------------------------------------------------
    sub = t["ProductSubcategory"][["ProductSubcategoryID", "ProductCategoryID", "Name"]].rename(
        columns={"Name": "product_subcategory"})
    cat = t["ProductCategory"][["ProductCategoryID", "Name"]].rename(columns={"Name": "product_category"})
    prod = (t["Product"][["ProductID", "ProductNumber", "Name", "MakeFlag", "StandardCost",
                          "ListPrice", "ProductSubcategoryID"]]
            .merge(sub, on="ProductSubcategoryID", how="left")
            .merge(cat, on="ProductCategoryID", how="left")
            .rename(columns={"ProductNumber": "product_number", "Name": "product_name",
                             "MakeFlag": "make_flag", "StandardCost": "standard_cost",
                             "ListPrice": "list_price"})
            .drop(columns=["ProductSubcategoryID", "ProductCategoryID"]))
    ship = t["ShipMethod"][["ShipMethodID", "Name"]].rename(columns={"Name": "ship_method"})

    # ---- BP1 Production: work order x routing step ------------------------------
    wo = t["WorkOrder"].merge(t["ScrapReason"][["ScrapReasonID", "Name"]].rename(
        columns={"Name": "scrap_reason"}), on="ScrapReasonID", how="left")
    rt = t["WorkOrderRouting"].drop(columns=["ProductID", "ModifiedDate"])
    prd = wo.merge(rt, on="WorkOrderID", how="left").merge(
        t["Location"][["LocationID", "Name"]].rename(columns={"Name": "work_center"}),
        on="LocationID", how="left")
    prd = pd.DataFrame({
        "record_id": "PRD-" + prd["WorkOrderID"] + "-" + prd["OperationSequence"].fillna("0"),
        "process_type": "PRODUCTION",
        "document_id": prd["WorkOrderID"],
        "line_no": prd["OperationSequence"],
        "ProductID": prd["ProductID"],
        "event_date": prd["StartDate"],
        "due_date": prd["DueDate"],
        "completion_date": prd["EndDate"],
        "partner_type": "INTERNAL",
        "work_center": prd["work_center"],
        "qty_ordered": prd["OrderQty"],
        "qty_good": prd["StockedQty"],
        "qty_scrapped_or_rejected": prd["ScrappedQty"],
        "scrap_reason": prd["scrap_reason"],
        "scheduled_start": prd["ScheduledStartDate"],
        "scheduled_end": prd["ScheduledEndDate"],
        "actual_start": prd["ActualStartDate"],
        "actual_end": prd["ActualEndDate"],
        "actual_resource_hrs": prd["ActualResourceHrs"],
        "planned_cost": prd["PlannedCost"],
        "actual_cost": prd["ActualCost"],
        "modified_date": prd["ModifiedDate"],
    })

    # ---- BP2 Logistics: sales order line shipments ------------------------------
    soh = t["SalesOrderHeader"].merge(ship, on="ShipMethodID", how="left").merge(
        t["SalesTerritory"][["TerritoryID", "Name", "CountryRegionCode", "Group"]].rename(
            columns={"Name": "territory", "CountryRegionCode": "country_code", "Group": "territory_group"}),
        on="TerritoryID", how="left")
    so = t["SalesOrderDetail"].merge(
        soh.drop(columns=["rowguid", "ModifiedDate"]), on="SalesOrderID", how="left")
    shp = pd.DataFrame({
        "record_id": "SHP-" + so["SalesOrderID"] + "-" + so["SalesOrderDetailID"],
        "process_type": "SHIPMENT",
        "document_id": so["SalesOrderID"],
        "line_no": so["SalesOrderDetailID"],
        "ProductID": so["ProductID"],
        "event_date": so["OrderDate"],
        "due_date": so["DueDate"],
        "completion_date": so["ShipDate"],
        "partner_type": "CUSTOMER",
        "partner_id": so["CustomerID"],
        "territory": so["territory"],
        "country_code": so["country_code"],
        "territory_group": so["territory_group"],
        "ship_method": so["ship_method"],
        "order_status": so["Status"],
        "online_order_flag": so["OnlineOrderFlag"],
        "qty_ordered": so["OrderQty"],
        "unit_price": so["UnitPrice"],
        "unit_price_discount": so["UnitPriceDiscount"],
        "line_amount": so["LineTotal"],
        "header_freight": so["Freight"],
        "header_subtotal": so["SubTotal"],
        "carrier_tracking_number": so["CarrierTrackingNumber"],
        "modified_date": so["ModifiedDate"],
    })

    # ---- BP3 Supply chain: purchase order lines ---------------------------------
    poh = t["PurchaseOrderHeader"].merge(ship, on="ShipMethodID", how="left").merge(
        t["Vendor"][["BusinessEntityID", "AccountNumber", "Name", "CreditRating", "PreferredVendorStatus"]]
        .rename(columns={"BusinessEntityID": "VendorID", "Name": "vendor_name"}), on="VendorID", how="left")
    po = t["PurchaseOrderDetail"].merge(poh.drop(columns=["ModifiedDate"]), on="PurchaseOrderID", how="left")
    pv = t["ProductVendor"][["ProductID", "BusinessEntityID", "AverageLeadTime", "StandardPrice"]].rename(
        columns={"BusinessEntityID": "VendorID"})
    po = po.merge(pv, on=["ProductID", "VendorID"], how="left")
    pur = pd.DataFrame({
        "record_id": "PUR-" + po["PurchaseOrderID"] + "-" + po["PurchaseOrderDetailID"],
        "process_type": "PURCHASING",
        "document_id": po["PurchaseOrderID"],
        "line_no": po["PurchaseOrderDetailID"],
        "ProductID": po["ProductID"],
        "event_date": po["OrderDate"],
        "due_date": po["DueDate"],
        "completion_date": po["ShipDate"],
        "partner_type": "VENDOR",
        "partner_id": po["VendorID"],
        "partner_name": po["vendor_name"],
        "vendor_credit_rating": po["CreditRating"],
        "vendor_preferred_flag": po["PreferredVendorStatus"],
        "vendor_avg_lead_time_days": po["AverageLeadTime"],
        "vendor_standard_price": po["StandardPrice"],
        "ship_method": po["ship_method"],
        "order_status": po["Status"],
        "qty_ordered": po["OrderQty"],
        "qty_received": po["ReceivedQty"],
        "qty_scrapped_or_rejected": po["RejectedQty"],
        "qty_good": po["StockedQty"],
        "unit_price": po["UnitPrice"],
        "line_amount": po["LineTotal"],
        "header_freight": po["Freight"],
        "header_subtotal": po["SubTotal"],
        "modified_date": po["ModifiedDate"],
    })

    df = pd.concat([prd, shp, pur], ignore_index=True, sort=False)
    df = df.merge(prod, on="ProductID", how="left").rename(columns={"ProductID": "product_id"})
    df["is_export"] = df["country_code"].notna() & (df["country_code"] != "US")
    df["is_service_part"] = df["product_category"].isin(["Components", "Accessories"])

    # ---- duplicate guard ---------------------------------------------------------
    exact_dupes = int(df.duplicated().sum())
    key_dupes = int(df["record_id"].duplicated().sum())
    if key_dupes:
        raise SystemExit(f"Duplicate record_id found: {key_dupes}")

    OUT.mkdir(parents=True, exist_ok=True)
    df.to_csv(OUT / "aw_manufacturing_ops_integrated.csv", index=False)
    df.to_parquet(OUT / "aw_manufacturing_ops_integrated.parquet", index=False)

    profile = {
        "rows_total": len(df),
        "columns": df.shape[1],
        "rows_by_process": df["process_type"].value_counts().to_dict(),
        "exact_duplicate_rows": exact_dupes,
        "duplicate_record_id": key_dupes,
        "event_date_range": {p: [g["event_date"].min(), g["event_date"].max()]
                             for p, g in df.groupby("process_type")},
        "export_shipment_rows": int((df["process_type"].eq("SHIPMENT") & df["is_export"]).sum()),
        "export_service_part_rows": int((df["process_type"].eq("SHIPMENT") & df["is_export"]
                                         & df["is_service_part"]).sum()),
        "null_pct_top": (df.isna().mean().mul(100).round(1).sort_values(ascending=False)
                         .head(12).to_dict()),
        "product_categories": df["product_category"].value_counts(dropna=False).to_dict(),
    }
    (OUT / "dq_profile_integrated.json").write_text(json.dumps(profile, indent=2, default=str))
    print(json.dumps(profile, indent=2, default=str))


if __name__ == "__main__":
    main()
