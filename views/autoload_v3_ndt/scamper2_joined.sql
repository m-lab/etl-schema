--
-- scamper2_joined - joins the raw scamper2 and annotation2 autoload v3 tables
-- with standard columns. Annotations are joined by connection UUID, date and
-- org. The org column is not part of the output, to match the columns of the
-- v2 per-org scamper2_joined views.
--
WITH scamper2 AS (
  SELECT
    raw.Metadata.UUID AS id,
    *
  FROM `{{.ProjectID}}.autoload_v3_ndt.scamper2_raw`
), ann2 AS (
  SELECT raw.UUID AS id, *
  FROM `{{.ProjectID}}.autoload_v3_ndt.annotation2_raw`
)

SELECT
  -- Standard column order.
  scamper2.id,
  scamper2.date,
  scamper2.archiver,
  ann2.raw.server,
  ann2.raw.client,
  scamper2.raw
FROM scamper2 LEFT JOIN ann2
  ON scamper2.id = ann2.id AND scamper2.date = ann2.date AND scamper2.org = ann2.org
WHERE scamper2.id IS NOT NULL
