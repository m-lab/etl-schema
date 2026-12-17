--
-- This view is a union of hopannotation2 data from the legacy and dynamic fleets.
-- The parser (legacy) and archiver (dynamic) columns differ and are left out.
--
-- Legacy rows are already unique per id. Autoloaded rows are not, because
-- traceroute-caller can annotate the same hop more than once a day, so only
-- the earliest annotation per id and date is kept.
--
SELECT id, date, raw FROM `{{.ProjectID}}.ndt_raw.hopannotation2`
  UNION ALL
SELECT raw.ID AS id, date, raw FROM `{{.ProjectID}}.autojoin_autoload_v2_ndt.hopannotation2_union`
QUALIFY ROW_NUMBER() OVER (PARTITION BY raw.ID, date ORDER BY raw.Timestamp) = 1
  UNION ALL
SELECT raw.ID AS id, date, raw FROM `{{.ProjectID}}.autojoin_autoload_v3_ndt.hopannotation2`
QUALIFY ROW_NUMBER() OVER (PARTITION BY raw.ID, date ORDER BY raw.Timestamp) = 1
