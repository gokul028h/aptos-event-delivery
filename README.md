# Ordered event delivery

FastAPI ingress and two independently replaceable workers share a local SQLite WAL volume. A delivery stream is (tenant, endpoint, partition key). Accept commits event and fan-out atomically. Only its earliest unresolved delivery may be dispatched. Time-limited claims permit crash recovery; retries reuse the same delivery ID. Acknowledgement is conditional on current ownership. The partner must durably deduplicate delivery IDs. Single-host deployment is deliberate.
