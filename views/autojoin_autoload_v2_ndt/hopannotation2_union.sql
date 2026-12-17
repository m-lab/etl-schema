--
-- This view is a pass-through for all hopannotation2 data from autonode deployments.
--
-- traceroute-caller can annotate the same hop more than once a day, and the
-- autoloader has no deduplication step, so only the earliest annotation per id
-- and date is kept.
--
SELECT * FROM `{{AUTOJOIN_PROJECT}}.autoload_v2_ndt.hopannotation2_union`
QUALIFY ROW_NUMBER() OVER (PARTITION BY raw.ID, date ORDER BY raw.Timestamp) = 1
