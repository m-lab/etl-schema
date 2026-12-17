--
-- This view is a pass-through for all hopannotation2 data from autonode deployments.
--
SELECT * FROM `{{AUTOJOIN_PROJECT}}.autoload_v2_ndt.hopannotation2_union`
