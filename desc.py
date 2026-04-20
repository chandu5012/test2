from pyspark.sql import SparkSession
import os
import re
import sys

# ==========================================================
# 🔹 ARGUMENTS
# ==========================================================
if len(sys.argv) != 4:
    print("Usage: spark-submit script.py <db_name> <input_dir> <output_dir>")
    sys.exit(1)

hive_db = sys.argv[1]
input_dir = sys.argv[2]
output_dir = sys.argv[3]

# ==========================================================
# 🔹 SPARK SESSION
# ==========================================================
spark = SparkSession.builder \
    .appName("HQL_Transformer") \
    .enableHiveSupport() \
    .getOrCreate()

if not os.path.exists(output_dir):
    os.makedirs(output_dir)

# ==========================================================
# 🔹 GET HIVE SCHEMA (EXCLUDE PARTITIONS)
# ==========================================================
def get_hive_schema(table_name):

    query = "DESC {0}.{1}".format(hive_db, table_name)
    desc_df = spark.sql(query)

    rows = desc_df.collect()

    schema_dict = {}
    partition_section = False

    for row in rows:
        col_name = row["col_name"]
        data_type = row["data_type"]

        if not col_name:
            continue

        col_name = col_name.strip()

        # Partition section starts
        if col_name.startswith("# Partition"):
            partition_section = True
            continue

        # Skip partition columns
        if partition_section:
            continue

        # Skip metadata rows
        if col_name.startswith("#"):
            continue

        schema_dict[col_name.lower()] = data_type.strip().lower()

    return schema_dict


# ==========================================================
# 🔹 TRANSFORM SELECT CLAUSE (CASE-INSENSITIVE MATCH)
# ==========================================================
def transform_select_clause(hql_query, hive_schema):

    match = re.search(r"select(.*?)from", hql_query, re.IGNORECASE | re.DOTALL)

    if not match:
        return hql_query

    select_part = match.group(1)
    columns = select_part.split(",")

    new_columns = []

    for col_expr in columns:

        original_expr = col_expr.strip()
        lower_expr = original_expr.lower()

        updated_expr = original_expr

        # Skip if already trimmed
        if "trim(" in lower_expr:
            new_columns.append(original_expr)
            continue

        for col in hive_schema:
            dtype = hive_schema[col]

            if dtype != "string":
                continue

            # 🔹 Alias case: t.COL or t.col
            pattern_alias = r'\b(\w+)\.' + re.escape(col) + r'\b'
            match_alias = re.search(pattern_alias, lower_expr, re.IGNORECASE)

            if match_alias:
                alias = match_alias.group(1)
                updated_expr = "trim({0}.{1}) as {1}".format(alias, col)
                break

            # 🔹 Normal column case-insensitive match
            pattern = r'\b' + re.escape(col) + r'\b'
            if re.search(pattern, lower_expr, re.IGNORECASE):
                updated_expr = "trim({0}) as {0}".format(col)
                break

        new_columns.append(updated_expr)

    # Rebuild SELECT
    new_select = " " + ", ".join(new_columns) + " "

    hql_query = hql_query.replace(select_part, new_select)

    return hql_query


# ==========================================================
# 🔹 MAIN PROCESS LOOP
# ==========================================================
files = os.listdir(input_dir)

for file_name in files:

    if not (file_name.endswith(".sql") and file_name.startswith("dsas.shaw.")):
        continue

    print("Processing: " + file_name)

    try:
        # Extract table name
        parts = file_name.split(".")
        if len(parts) < 3:
            print("Skipping invalid file: " + file_name)
            continue

        table_name = parts[2]

        # Get schema
        hive_schema = get_hive_schema(table_name)

        # Read HQL
        input_path = os.path.join(input_dir, file_name)
        f = open(input_path, "r")
        hql_query = f.read()
        f.close()

        # Transform
        updated_query = transform_select_clause(hql_query, hive_schema)

        # Write output
        output_path = os.path.join(output_dir, file_name)
        f = open(output_path, "w")
        f.write(updated_query)
        f.close()

        print("Completed: " + file_name)

    except Exception as e:
        print("Error in file " + file_name + " : " + str(e))


print("All files processed successfully")
