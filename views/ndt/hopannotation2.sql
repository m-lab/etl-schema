--
-- This view is a union of hopannotation2 data from the legacy and dynamic fleets.
-- The parser (legacy) and archiver (dynamic) columns differ and are left out.
--
SELECT id, date, raw FROM `{{.ProjectID}}.ndt_raw.hopannotation2`
  UNION ALL
SELECT raw.ID AS id, date, raw FROM `{{.ProjectID}}.autojoin_autoload_v2_ndt.hopannotation2_union`
  UNION ALL
SELECT raw.ID AS id, date, raw FROM `{{.ProjectID}}.autojoin_autoload_v3_ndt.hopannotation2`
