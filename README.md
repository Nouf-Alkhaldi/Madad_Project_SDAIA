
# Madad | Capstone Project

**End-to-End Data Engineering Mini-Lakehouse**

## Project Overview

Madad is an end-to-end data engineering project designed to address data quality, duplicate events, and delayed arrivals in order fulfilment and shipment tracking.

The project integrates batch and streaming data processing to deliver reliable, auditable, and point-in-time analytical datasets for fulfilment, data engineering, and analytics teams.

The pipeline prepares shipment-related features for downstream analytics and potential machine learning applications without training or deploying a model.

## Business Objectives

- Build a reliable batch and streaming data pipeline.
- Preserve raw data and source traceability.
- Implement data quality and deduplication rules.
- Generate accurate point-in-time analytical snapshots.
- Protect published data from invalid updates.
- Ensure consistency between batch and streaming processing.

## Solution Architecture

The project follows the Medallion Architecture, organizing data into Bronze, Silver, and Gold layers based on its level of quality and processing.

```mermaid
flowchart TD
    A[Batch JSONL Files] --> C[Delta Bronze]
    B[Incremental JSONL Files] --> S[Spark Structured Streaming]
    CP[Stream Checkpoint] -. Tracks Progress .-> S
    S --> C
    C --> D[Data Quality and Deduplication]
    D --> E[Delta Silver]
    D --> F[Quarantine]
    D --> G[Replay Audit]
    E --> H[Quality Gate and Point-in-Time Transformation]
    H --> I[Delta Gold]
    I --> J[Downstream Analytics]

    style C fill:#98612F,color:#ffffff
    style E fill:#667B92,color:#ffffff
    style I fill:#A57D13,color:#ffffff
```

### Data Layers

| Layer | Description |
|---|---|
| Bronze | Preserves all incoming arrivals, original JSON payloads, and source file names. |
| Silver | Maintains one validated and deduplicated event per event ID. |
| Quarantine | Stores invalid or conflicting records with their rejection reasons. |
| Replay Audit | Tracks exact replays without counting them as new business events. |
| Gold | Provides one analytical record per eligible order and daily snapshot. |

## Data Model

The project uses synthetic order events representing order creation, shipment, and delivery.

| Field | Description |
|---|---|
| order_id | Unique identifier of an order. |
| event_id | Unique identifier of a business event. |
| arrival_id | Identifier of an individual incoming record, including replays. |
| event_time | Represents when the business event occurred. |
| arrival_time | Represents when the event became available to the pipeline. |
| warehouse | Identifies the warehouse associated with the order. |
| event_type | Represents CREATED, SHIPPED, or DELIVERED events. |
| batch_id | Identifies the batch or streaming source category. |

### Point-in-Time Processing

The Gold layer applies a daily cutoff of **09:00 UTC**.

Both event time and arrival time must be strictly earlier than the cutoff.

Only orders created on the snapshot date whose creation events were available before the cutoff are eligible for the corresponding daily snapshot.

This approach prevents future information from being included in historical analytical datasets.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Pipeline implementation |
| PySpark 4.0.1 | Data processing and transformations |
| Delta Lake 4.0.0 | Table storage, transactions, and version management |
| Spark Structured Streaming | Incremental file ingestion |
| JSON Lines (JSONL) | Source data format |
| Google Colab | Execution environment |
| GitHub | Version control and project documentation |

The PySpark and Delta Lake versions are pinned in the notebook environment configuration.

## Implementation

### Environment Setup

- Configure compatible PySpark and Delta Lake dependencies.
- Validate Java availability.
- Initialize the Spark session and configure UTC.
- Verify Delta Lake read and write operations.

### Phase 1 — Batch Data Ingestion

- Generate synthetic order event data.
- Ingest raw events into the Delta Bronze layer.
- Preserve original payloads and source information.
- Compare ETL and ELT processing approaches.

### Phase 2 — Data Quality and Transformation

- Apply data contract and validation rules.
- Deduplicate events using event IDs.
- Separate rejected records and exact replays.
- Build the validated Silver layer.
- Generate point-in-time Gold snapshots.
- Validate publishing safeguards and targeted data recovery.

### Phase 3 — Streaming and Reconciliation

- Ingest incremental data using Spark Structured Streaming.
- Track ingestion progress using checkpoints.
- Reuse existing Silver and Gold transformation logic.
- Reconcile batch and streaming results.
- Validate single-order and bulk feature consistency.
- Generate the final data quality report.

## Getting Started

### Project Notebook

[Nouf_Alkhaldi_SDAIA_Madad_Project.ipynb](Nouf_Alkhaldi_SDAIA_Madad_Project.ipynb)

### Execution Instructions

1. Open the project notebook in Google Colab.
2. Select a CPU runtime.
3. Execute both Environment Setup cells in order.
4. Wait for the Setup OK confirmation.
5. Execute Phase 1 — Batch Data Ingestion.
6. Execute Phase 2 — Data Quality and Transformation.
7. Execute Phase 3 — Streaming and Reconciliation.
8. Execute the final Technical Self-Check.

Internet access is required during the initial setup to download dependencies.

No API key, Docker, GPU, or paid service is required.

### Runtime Management

A fresh Colab runtime requires rebuilding temporary tables and the streaming checkpoint by executing the notebook from the beginning.

Within the same runtime, reusing the existing checkpoint with unchanged source files prevents previously processed files from being ingested again.

Fresh-runtime reproducibility should be confirmed through a complete execution from Environment Setup to Final Technical Validation.

## Results and Validation

### Phase 1 — Batch Data Ingestion

| Metric | Verified Result |
|---|---|
| Initial Bronze arrivals | 12 |
| Distinct CREATED orders | O1, O2, O3 |
| ETL and ELT reconciliation | Passed |
| Original payload preservation | Passed |
| Source traceability | Passed |

Both ETL and ELT processing approaches returned the same three distinct orders.

The Bronze layer preserved all incoming records, including duplicate and invalid events, to support data traceability and auditing.

Evidence: Notebook sections 1.1 and 1.2.

### Phase 2 — Data Quality and Recovery

| Metric | Verified Result |
|---|---:|
| Raw arrivals | 12 |
| Unique valid events | 9 |
| Quarantined records | 2 |
| Exact replays | 1 |
| Gold snapshots | 5 |
| Publishing quality gate | Passed |
| Targeted backfill and recovery | Passed |

**Data Reconciliation:**

12 raw arrivals = 9 unique events + 2 rejected records + 1 exact replay.

#### Quality Gate and Recovery

A controlled test introduced a delivery event that occurred before shipment.

The publishing quality gate successfully rejected the invalid business scenario without creating a new Gold table version.

The affected snapshot date was subsequently rebuilt using validated Silver data, while the unaffected date remained unchanged.

Delta table version history was used to verify data integrity and recovery.

Evidence: Notebook sections 2.1, 2.2, and 2.3.

### Phase 3 — Streaming and Reconciliation

| Metric | Verified Result |
|---|---:|
| Total Bronze arrivals | 17 |
| Unique Silver events | 12 |
| Quarantined records | 3 |
| Exact replays | 2 |
| Gold snapshots | 5 |
| First incremental file | 2 arrivals |
| Second incremental file | 3 arrivals |
| Checkpoint rerun | 0 new rows |
| Batch versus Streaming | Passed |
| Bulk versus Single-Order Features | Passed |

**Final Data Reconciliation:**

17 raw arrivals = 12 unique events + 3 rejected records + 2 exact replays.

The batch and streaming processing paths produced consistent Silver events and Gold feature values.

Reusing the same streaming checkpoint prevented additional ingestion of previously processed files.

Evidence: Notebook sections 3.1 and 3.2.

## Key Engineering Findings

### File-Level vs Event-Level Deduplication

Streaming checkpoints prevent previously processed source files from being ingested again.

However, a new file may contain a previously received business event. Such records are preserved in Bronze and evaluated using event-level deduplication rules.

Arrival A16 repeats event E04 with identical business fields. Bronze retains the new arrival, the Replay Audit records it as an exact replay, and Silver maintains only one instance of E04.

### Late Arrival Handling

Event E15 occurred at 08:55 UTC but arrived at 10:05 UTC.

Although the event is valid in Silver, it is excluded from the 09:00 UTC Gold snapshot because it was not available before the decision cutoff.

A separate validation at 11:00 UTC confirms that the event becomes available at a later cutoff without changing the stored 09:00 snapshot.

### Incremental Updates

Event E14 represents a shipment for order O5.

Since both event time and arrival time are before 09:00 UTC, the event is included in the Gold snapshot, increasing the known event count from one to two and updating the shipment status.

## Technical Validation

All 11 automated technical checks passed successfully.

| Assessment Area | Score |
|---|---:|
| Batch Data Ingestion | 15/15 |
| Data Quality and Transformation | 30/30 |
| Streaming and Reconciliation | 20/20 |
| **Automated Technical Self-Check** | **65/65** |

The automated validation covers:

- Raw data preservation and source traceability.
- ETL and ELT consistency.
- Data quality and quarantine rules.
- Event deduplication and replay handling.
- Gold snapshot accuracy.
- Point-in-time cutoff validation.
- Publishing safeguards and data recovery.
- Streaming ingestion and checkpoint validation.
- Batch and streaming reconciliation.
- Bulk and single-order feature consistency.
- Final data quality reporting.

The complete validation report is available at the end of the [project notebook](Nouf_Alkhaldi_SDAIA_Madad_Project.ipynb).

The score represents automated technical validation only and does not represent the final workshop grade.

## Conclusion

Madad demonstrates an end-to-end approach to building a reliable Mini-Lakehouse that integrates batch and streaming ingestion, data quality enforcement, event deduplication, and point-in-time analytics.

The Medallion Architecture provides a structured approach to separating raw data, trusted events, and analytical features while supporting traceability and controlled data recovery.

The verified results demonstrate consistency across processing approaches and support reliable downstream analytics.

## Project Limitations

- The project uses a small synthetic dataset.
- Processing is performed in a local Google Colab CPU environment.
- Streaming is simulated through incremental file arrivals.
- Delta tables and checkpoints are stored in temporary runtime storage.
- Processing times do not represent production-scale performance or scalability.
- No machine learning model is trained or deployed.

## Project Structure

```
Madad_Project_SDAIA/
├── Nouf_Alkhaldi_SDAIA_Madad_Project.ipynb
└── README.md
```

## Acknowledgment

This project was developed as part of the Madad Modern Data Engineering workshop using the provided starter notebook and synthetic datasets.

#### References

#### References

- [Madad Modern Data Engineering Workshop](https://github.com/almiyead-rgb/madad-ae306-data-engineering-labs)
- [SDAIA Academy](https://github.com/SDAIAAcademy)

**Developed by Nouf Hamad Alkhaldi**
