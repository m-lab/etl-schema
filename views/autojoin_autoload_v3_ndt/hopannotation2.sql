--
-- This view is a pass-through for all autoload v3 hopannotation2 data from
-- autonode deployments, without the org column.
--
SELECT * EXCEPT ( org ) FROM `{{AUTOJOIN_PROJECT}}.autoload_v3_ndt.hopannotation2_raw`
