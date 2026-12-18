--
-- This view is a pass-through for all autoload v3 hopannotation2 data from
-- autonode deployments, without the org column.
--
-- traceroute-caller can annotate the same hop more than once a day, and the
-- autoloader has no deduplication step, so only the earliest annotation per id
-- and date is kept.
--
SELECT * EXCEPT ( org ) FROM `{{AUTOJOIN_PROJECT}}.autoload_v3_ndt.hopannotation2_raw`
QUALIFY ROW_NUMBER() OVER (PARTITION BY raw.ID, date ORDER BY raw.Timestamp) = 1
