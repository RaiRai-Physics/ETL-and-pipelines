# Data Quality Rules

- Lines must reference valid plants.
- Machines must reference valid lines.
- Materials must reference valid suppliers.
- Work orders must reference valid products and lines.
- Production runs must reference valid work orders.
- Telemetry must reference valid machines and have parseable timestamps/power.
- Quality inspections must reference valid production runs.
- Maintenance orders must reference valid machines.
- Inventory must reference valid materials and contain numeric on-hand quantities.
- Supplier receipts must reference valid suppliers/materials and contain numeric received quantities.
- Invalid data is written to Quarantine, never silently discarded.
