<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Metadata Injection Sample: DWH Staging Area Loader

This sample demonstrates how **Apache Hop Metadata Injection (MDI)** replaces 10 repetitive file-to-table pipelines with **one reusable template pipeline**, driven completely by external **YAML metadata files**.

Instead of building and maintaining separate pipelines for every source file, each source file type is described declaratively in its own YAML file under `metadata/`. At runtime, Apache Hop reads each YAML specification, injects the file format, column schema, standardized staging column names, audit metadata, and target table name into a single template pipeline, and loads all 10 staging tables into a local embedded **SQLite** database (`dwh-staging-sqlite` at `${java.io.tmpdir}/hop-dwh-staging.db`).

## How It Works

```text
00-dwh-staging-mdi-main.hwf
  ├── 01-load-all-staging-tables.hpl      (Lists metadata/*.yaml and loops once per YAML file)
  │     └── 02-inject-and-load-staging-table.hpl   (Reads 1 YAML file -> injects 3 streams into MDI)
  │           └── 03-staging-load-template.hpl     (Reusable template: Read -> Rename -> Audit -> Timestamp -> Table Output)
  └── 04-verify-staging-tables.hpl        (Queries SQLite sqlite_master & logs row counts for all 10 stg_* tables)
```

### Key Metadata Injection Concepts Demonstrated

1. **Template Pipeline (`03-staging-load-template.hpl`)**
   - Defines the shared Data Warehouse staging pattern once:
     1. **Read source file** (`TextFileInput2`): unconfigured — receives file path, `CSV`/`Fixed` mode, delimiter, enclosure, encoding, header/footer counts, and column definitions via MDI.
     2. **Map to staging columns** (`SelectValues`): unconfigured — receives source-to-staging column renames via MDI.
     3. **Add staging audit fields** (`Constant`): unconfigured — receives `stg_source_system` and `stg_source_file` constants via MDI.
     4. **Add load timestamp** (`SystemInfo`): statically configured once in the template (`stg_load_ts = system date (fixed)`), showing that injected and static transforms work seamlessly together.
     5. **Load staging table** (`TableOutput`): connected to `dwh-staging-sqlite` with **Auto update table structure** + **Always drop and recreate** enabled, and receives `TARGET_TABLE` (`stg_*`) via MDI.
2. **Heterogeneous Metadata Streams (`02-inject-and-load-staging-table.hpl`)**
   - Three incoming streams with different row structures feed the single **ETL metadata injection** transform:
     - **File & target settings** (1 row) from `$.source.*` and `$.target.table`
     - **Audit constants** (2 rows) normalized from `source_system` and `source_file_name`
     - **Column definitions** (N rows) from `$.columns[*]`
3. **Zero-Code Extensibility (`01-load-all-staging-tables.hpl`)**
   - Uses `Get file names` + `Pipeline executor` to iterate through every `*.yaml` file in `metadata/`. Adding an 11th source file only requires adding a new YAML file and data file—no Hop pipeline changes required.

## The 10 Source File Types

| # | YAML Metadata | Source File | Source System | Target Table | Format Highlights | Rows |
|---|---|---|---|---|---|---:|
| 01 | `metadata/01-customers.yaml` | `files/customers.csv` | `CRM` | `stg_customers` | Comma CSV, double-quoted commas, ISO dates (`yyyy-MM-dd`), booleans | 10 |
| 02 | `metadata/02-products.yaml` | `files/products.csv` | `PIM` | `stg_products` | European semicolon CSV, comma decimals & dot grouping (`1.299,95`), `dd/MM/yyyy` dates | 10 |
| 03 | `metadata/03-categories.yaml` | `files/categories.txt` | `PIM` | `stg_categories` | Tab-delimited TSV (`\t`), no enclosure | 9 |
| 04 | `metadata/04-orders.yaml` | `files/orders.txt` | `OMS` | `stg_orders` | Pipe-delimited PSV (`\|`), full timestamps (`yyyy-MM-dd HH:mm:ss`) | 10 |
| 05 | `metadata/05-order-items.yaml` | `files/order-items.csv` | `OMS` | `stg_order_items` | Comma CSV with **2 header lines** (export banner + header row) | 14 |
| 06 | `metadata/06-suppliers.yaml` | `files/suppliers.txt` | `ERP` | `stg_suppliers` | Pipe-delimited with **single-quote** enclosure (`'`) | 8 |
| 07 | `metadata/07-warehouses.yaml` | `files/warehouses.csv` | `WMS` | `stg_warehouses` | **Headerless** CSV (`header: "N"`, schema defined purely in YAML) | 6 |
| 08 | `metadata/08-inventory.yaml` | `files/inventory.txt` | `WMS` | `stg_inventory` | **Fixed-width** flat file (`file_type: Fixed`, explicit `position` & `length`, `yyyyMMdd`) | 10 |
| 09 | `metadata/09-payments.yaml` | `files/payments.csv` | `PSP` | `stg_payments` | Semicolon CSV with **1 trailer/footer line** skipped (`footer: "Y"`) | 8 |
| 10 | `metadata/10-shipments.yaml` | `files/shipments.txt` | `TMS` | `stg_shipments` | **Caret-delimited** (`^`), US `MM/dd/yyyy` dates, nullable delivered dates | 8 |

## Running the Sample

1. Open the **`samples`** project in Hop GUI.
2. Open `metadata-injection/dwh-staging/00-dwh-staging-mdi-main.hwf` and click **Run** (using the `local` workflow run configuration).
3. Inspect the log output from `04-verify-staging-tables.hpl` showing all 10 `stg_*` tables and their row counts, or open **Metadata -> Relational Database Connection -> `dwh-staging-sqlite` -> Explore** to browse the staged tables and data directly in Hop GUI.

## Inspecting / Debugging the Generated Pipeline

Metadata Injection builds and executes the configured pipeline in memory by default. To see the concrete pipeline that Hop generates for any source file:

1. Open `metadata-injection/dwh-staging/02-inject-and-load-staging-table.hpl`.
2. Click **Run** and set:
   - `PRM_YAML_FILE`: `${PROJECT_HOME}/metadata-injection/dwh-staging/metadata/08-inventory.yaml` (or any of the 10 YAML files)
   - `PRM_TARGET_PIPELINE_FILE`: `${java.io.tmpdir}/generated-inventory-load.hpl`
3. Open `${java.io.tmpdir}/generated-inventory-load.hpl` in Hop GUI to see every injected property on `Read source file`, `Map to staging columns`, `Add staging audit fields`, and `Load staging table`.
