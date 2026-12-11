-- 01 - Load the raw USGS extract with an explicit schema (no type inference surprises).
-- __RAW_CSV__ and __ALIASES_CSV__ are replaced by the Python driver with local copies of the S3 objects.
SET TimeZone = 'UTC';

CREATE OR REPLACE TABLE raw AS
SELECT * FROM read_csv('__RAW_CSV__', header = true, auto_detect = false, columns = {
    'time': 'TIMESTAMPTZ', 'latitude': 'DOUBLE', 'longitude': 'DOUBLE', 'depth': 'DOUBLE',
    'mag': 'DOUBLE', 'magType': 'VARCHAR', 'nst': 'INTEGER', 'gap': 'DOUBLE', 'dmin': 'DOUBLE',
    'rms': 'DOUBLE', 'net': 'VARCHAR', 'id': 'VARCHAR', 'updated': 'TIMESTAMPTZ', 'place': 'VARCHAR',
    'type': 'VARCHAR', 'horizontalError': 'DOUBLE', 'depthError': 'DOUBLE', 'magError': 'DOUBLE',
    'magNst': 'INTEGER', 'status': 'VARCHAR', 'locationSource': 'VARCHAR', 'magSource': 'VARCHAR'});

CREATE OR REPLACE TABLE region_aliases AS
SELECT * FROM read_csv('__ALIASES_CSV__', header = true, auto_detect = false,
                       columns = {'alias': 'VARCHAR', 'canonical': 'VARCHAR', 'reason': 'VARCHAR'});

-- Region label derived from the free-text "place" field, before alias mapping.
--   "23 km ESE of Manay, Philippines"  -> "Philippines"
--   "south of the Fiji Islands"         -> "Fiji Islands"
--   "Izu Islands, Japan region"         -> "Japan"
CREATE OR REPLACE MACRO region_label(place) AS trim(
    regexp_replace(regexp_replace(regexp_replace(regexp_replace(
        split_part(regexp_replace(place, '^[0-9.]+ ?km [NSEW]{1,3} of ', ''), ', ', -1),
        '^(off|near) the ([a-z]+ )?coast of ', '', 'i'),
        '^(north|south|east|west|northeast|northwest|southeast|southwest) of ', '', 'i'),
        '^the ', '', 'i'),
        ' (region|earthquake|earthquake sequence)$', '', 'i'));
