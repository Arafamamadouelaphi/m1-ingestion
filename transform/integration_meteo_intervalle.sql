-- staging.meteo_raw -> integration.meteo, POUR UN INTERVALLE LOGIQUE [:debut, :fin[ (UTC)
-- Même MERGE que integration_meteo.sql (séance 3), avec un filtre sur l'instant de mesure :
-- le run du 10 décembre ne traite que les observations du 10 décembre.
-- Relançable : MERGE sur la clé métier (latitude, longitude, observed_at) -> jamais de doublon.
MERGE INTO meteo m
USING (
    SELECT latitude, longitude, observed_at, temperature_c, wind_kmh, staging_id, ingested_at
    FROM (
        SELECT j.latitude, j.longitude,
               FROM_TZ(TO_TIMESTAMP(SUBSTR(j.observed_at, 1, 16), 'YYYY-MM-DD"T"HH24:MI'), 'UTC') AS observed_at,
               j.temperature_c, j.wind_kmh,
               r.id AS staging_id, r.ingested_at,
               ROW_NUMBER() OVER (
                   PARTITION BY j.latitude, j.longitude, j.observed_at
                   ORDER BY r.ingested_at DESC, r.id DESC
               ) AS rn
        FROM staging.meteo_raw r,
             JSON_TABLE(r.payload, '$'
                 COLUMNS (
                     latitude      NUMBER(8,4)   PATH '$.latitude',
                     longitude     NUMBER(8,4)   PATH '$.longitude',
                     observed_at   VARCHAR2(32)  PATH '$.current.time',
                     temperature_c NUMBER(5,1)   PATH '$.current.temperature_2m',
                     wind_kmh      NUMBER(5,1)   PATH '$.current.wind_speed_10m'
                 )) j
        WHERE r.source = 'open-meteo'
    )
    WHERE rn = 1
      AND observed_at >= FROM_TZ(CAST(:debut AS TIMESTAMP), 'UTC')
      AND observed_at <  FROM_TZ(CAST(:fin   AS TIMESTAMP), 'UTC')
) s
ON (m.latitude = s.latitude AND m.longitude = s.longitude AND m.observed_at = s.observed_at)
WHEN MATCHED THEN UPDATE SET
    m.temperature_c = s.temperature_c,
    m.wind_kmh      = s.wind_kmh,
    m.staging_id    = s.staging_id,
    m.ingested_at   = s.ingested_at,
    m.transformed_at = SYSTIMESTAMP
    WHERE m.staging_id <> s.staging_id
WHEN NOT MATCHED THEN INSERT
    (latitude, longitude, observed_at, temperature_c, wind_kmh, staging_id, ingested_at)
    VALUES (s.latitude, s.longitude, s.observed_at, s.temperature_c, s.wind_kmh, s.staging_id, s.ingested_at)
