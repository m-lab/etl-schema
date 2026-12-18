--
-- This view is a pass-through for all scamper2 data from autonode deployments.
--
SELECT * FROM `{{AUTOJOIN_PROJECT}}.autoload_v2_ndt.scamper2_union`
