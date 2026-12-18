#!/bin/bash
#
# create_autojoin_dataset_views.sh creates all datasets and views for the
# autojoin pipeline. Like create_dataset_views.sh, every directory is a dataset
# name and every sql file within the dataset subdirectory should be a view query
# template.
#
# Example usage:
#
#  ./create_autojoin_dataset_views.sh "self" mlab-sandbox
#  ./create_autojoin_dataset_views.sh "self" mlab-oti

set -eu
USAGE="$0 <key-name> <source-project>"
KEYNAME=${1:?Please provide a key name to authorize operations or "self"}
SRC_PROJECT=${2:?Please provide source project: $USAGE}

# Setup environment.
BASEDIR=$( realpath $( dirname "${BASH_SOURCE[0]}" ) )
cd ${BASEDIR}

# Initialize library.
source ${BASEDIR}/create_view_lib.sh
create_view_init

echo "Creating autojoin views"
# TODO(soltesz): eliminate this in favor of automation within the autoloader.
# Discover autoload org datasets and their available tables using two queries:
# 1) Project-level SCHEMATA to find all autoload datasets.
# 2) A single UNION ALL across dataset-scoped INFORMATION_SCHEMA.TABLES.
#
# Both queries MUST pass --max_rows. `bq query` defaults to returning only 100
# result rows, which silently truncates discovery: the tables query below emits
# up to one row per (dataset, table), so with 4 tables per org the default cap
# covers only ~25 orgs and the rest are dropped from ndt7_union. Set a ceiling
# far above any realistic org/table count.
datasets=$( bq query --project_id ${SRC_PROJECT} --nouse_legacy_sql --format=csv --max_rows=1000000 \
  "SELECT schema_name FROM \`${SRC_PROJECT}\`.\`region-us\`.INFORMATION_SCHEMA.SCHEMATA
   WHERE schema_name LIKE 'autoload_v2_%_ndt'
     AND schema_name != 'autoload_v2_ndt'
   ORDER BY schema_name" \
  | tail -n +2 )

# Build a single UNION ALL query across all dataset INFORMATION_SCHEMA.TABLES
# to discover which tables exist in each dataset.
tables_query=""
for ds in $datasets ; do
  if [[ -n "$tables_query" ]]; then
    tables_query+=" UNION ALL "
  fi
  tables_query+="SELECT '${ds}' AS table_schema, table_name FROM \`${ds}\`.INFORMATION_SCHEMA.TABLES WHERE table_name IN ('ndt7_raw', 'annotation2_raw', 'scamper2_raw', 'hopannotation2_raw')"
done

table_info=""
if [[ -n "$tables_query" ]]; then
  table_info=$( bq query --project_id ${SRC_PROJECT} --nouse_legacy_sql --format=csv --max_rows=1000000 \
    "$tables_query" | tail -n +2 )
fi

# Org datasets with ndt7 data.
ndt7_raw_datasets=$( echo "$table_info" | grep ndt7_raw | cut -d, -f1 )
# Org datasets with annotation2 data. The ndt7_joined view joins ndt7_raw with
# annotation2_raw, so both tables must exist before the view can be created.
annotation2_datasets=$( echo "$table_info" | grep annotation2_raw | cut -d, -f1 )
# Only datasets with both ndt7_raw and annotation2_raw can build ndt7_joined.
ndt7_datasets=$( comm -12 \
  <( echo "$ndt7_raw_datasets" | sort -u ) \
  <( echo "$annotation2_datasets" | sort -u ) )
# Org datasets with scamper2 data (not all orgs run traceroute-caller).
scamper2_datasets=$( echo "$table_info" | grep scamper2_raw | cut -d, -f1 )
# Org datasets with hopannotation2 data.
hopannotation2_datasets=$( echo "$table_info" | grep hopannotation2_raw | cut -d, -f1 )

echo '-- Generated query' > ./autoload_v2_ndt/ndt7_union.sql
for ds in $ndt7_datasets ; do
  org=$( echo $ds | tr '_' ' ' | awk '{print $3}' )
  create_org_joined_view  ${SRC_PROJECT} ${org}
  if grep -q SELECT ./autoload_v2_ndt/ndt7_union.sql ; then
    # If there is already a SELECT statement in the union, append a "UNION ALL" before the next.
    echo 'UNION ALL' >> ./autoload_v2_ndt/ndt7_union.sql
  fi
  echo 'SELECT * FROM `{{.ProjectID}}.'$ds'.ndt7_joined`' >> ./autoload_v2_ndt/ndt7_union.sql
done

# Only deploy view if it contains at least one SELECT.
if grep -q SELECT ./autoload_v2_ndt/ndt7_union.sql ; then
  # NOTE: Must create "ndt7_union" last because it references the views above.
  create_view ${SRC_PROJECT} ${SRC_PROJECT} autoload_v2_ndt ./autoload_v2_ndt/ndt7_union.sql
fi

# scamper2 union across autojoin orgs. Each org's scamper2_raw is joined to its
# annotation2_raw (by connection UUID) to add server & client annotations before
# the union, mirroring the ndt7_joined pattern above.
echo '-- Generated query' > ./autoload_v2_ndt/scamper2_union.sql
for ds in $scamper2_datasets ; do
  org=$( echo $ds | tr '_' ' ' | awk '{print $3}' )
  create_org_scamper2_joined_view ${SRC_PROJECT} ${org}
  if grep -q SELECT ./autoload_v2_ndt/scamper2_union.sql ; then
    # If there is already a SELECT statement in the union, append a "UNION ALL" before the next.
    echo 'UNION ALL BY NAME' >> ./autoload_v2_ndt/scamper2_union.sql
  fi
  echo 'SELECT * FROM `{{.ProjectID}}.'$ds'.scamper2_joined`' >> ./autoload_v2_ndt/scamper2_union.sql
done

if grep -q SELECT ./autoload_v2_ndt/scamper2_union.sql ; then
  create_view ${SRC_PROJECT} ${SRC_PROJECT} autoload_v2_ndt ./autoload_v2_ndt/scamper2_union.sql
fi

# hopannotation2 union across autojoin orgs (no join needed, reference raw directly).
echo '-- Generated query' > ./autoload_v2_ndt/hopannotation2_union.sql
for ds in $hopannotation2_datasets ; do
  if grep -q SELECT ./autoload_v2_ndt/hopannotation2_union.sql ; then
    echo 'UNION ALL' >> ./autoload_v2_ndt/hopannotation2_union.sql
  fi
  echo 'SELECT * FROM `{{.ProjectID}}.'$ds'.hopannotation2_raw`' >> ./autoload_v2_ndt/hopannotation2_union.sql
done

if grep -q SELECT ./autoload_v2_ndt/hopannotation2_union.sql ; then
  create_view ${SRC_PROJECT} ${SRC_PROJECT} autoload_v2_ndt ./autoload_v2_ndt/hopannotation2_union.sql
fi

# Autoload v3 keeps every org in one table per datatype, so the joined views
# are static and need no per-org discovery. They are kept apart from the v2
# unions above; v2 and v3 are merged in the public ndt views.
v3_dataset=$( bq query --project_id ${SRC_PROJECT} --nouse_legacy_sql --format=csv --max_rows=1000000 \
  "SELECT schema_name FROM \`${SRC_PROJECT}\`.\`region-us\`.INFORMATION_SCHEMA.SCHEMATA
   WHERE schema_name = 'autoload_v3_ndt'" \
  | tail -n +2 )

v3_tables=""
if [[ -n "$v3_dataset" ]]; then
  v3_tables=$( bq query --project_id ${SRC_PROJECT} --nouse_legacy_sql --format=csv --max_rows=1000000 \
    "SELECT table_name FROM \`autoload_v3_ndt\`.INFORMATION_SCHEMA.TABLES
     WHERE table_name IN ('ndt7_raw', 'annotation2_raw', 'scamper2_raw')" \
    | tail -n +2 )
fi

# Both joined views need annotation2_raw.
if echo "$v3_tables" | grep -q annotation2_raw ; then
  if echo "$v3_tables" | grep -q ndt7_raw ; then
    create_view ${SRC_PROJECT} ${SRC_PROJECT} autoload_v3_ndt ./autoload_v3_ndt/ndt7_joined.sql
  fi
  if echo "$v3_tables" | grep -q scamper2_raw ; then
    create_view ${SRC_PROJECT} ${SRC_PROJECT} autoload_v3_ndt ./autoload_v3_ndt/scamper2_joined.sql
  fi
fi

echo "All views created successfully"
