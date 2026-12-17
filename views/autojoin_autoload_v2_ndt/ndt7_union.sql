--
-- This view is a pass-through for all annotated ndt7 data from autonode deployments.
--
SELECT * FROM `{{AUTOJOIN_PROJECT}}.autoload_v2_ndt.ndt7_union`
