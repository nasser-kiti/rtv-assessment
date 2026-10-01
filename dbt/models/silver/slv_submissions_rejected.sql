-- Quarantine: Bronze rows that cannot be attributed to a household
-- (e.g. the 2 fully blank rows in the year1 export). Kept, not dropped, so
-- row counts reconcile Bronze = valid + rejected (see tests).
select survey_cycle, source_file, source_row_number, row_hash, ingest_id, rejection_reason
from {{ ref('stg_survey__all') }}
where rejection_reason is not null
