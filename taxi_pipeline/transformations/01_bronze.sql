CREATE OR REFRESH STREAMING TABLE trips_bronze
COMMENT "Raw taxi trips ingested from the daily JSON files"
AS SELECT *, CURRENT_TIMESTAMP() AS arrival_time, _metadata.file_path AS source_file
FROM STREAM read_files("${landing_path}/*/*.json",
                       format => 'json',
                       inferColumnTypes => true);