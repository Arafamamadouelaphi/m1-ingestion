-- integration.meteo -> mart.temperature_jour, POUR UN INTERVALLE LOGIQUE [:debut, :fin[ (UTC)
-- Même MERGE que mart_temperature_jour.sql (séance 3), limité aux jours de l'intervalle.
-- Relançable : MERGE sur (jour, latitude, longitude), recalcul complet des agrégats du jour.
MERGE INTO temperature_jour t
USING (
    SELECT TRUNC(CAST(observed_at AT TIME ZONE 'UTC' AS DATE)) AS jour,
           latitude, longitude,
           MIN(temperature_c)            AS temp_min_c,
           MAX(temperature_c)            AS temp_max_c,
           ROUND(AVG(temperature_c), 1)  AS temp_moy_c,
           MAX(wind_kmh)                 AS vent_max_kmh,
           COUNT(*)                      AS nb_observations
    FROM integration.meteo
    WHERE observed_at >= FROM_TZ(CAST(:debut AS TIMESTAMP), 'UTC')
      AND observed_at <  FROM_TZ(CAST(:fin   AS TIMESTAMP), 'UTC')
    GROUP BY TRUNC(CAST(observed_at AT TIME ZONE 'UTC' AS DATE)), latitude, longitude
) s
ON (t.jour = s.jour AND t.latitude = s.latitude AND t.longitude = s.longitude)
WHEN MATCHED THEN UPDATE SET
    t.temp_min_c = s.temp_min_c, t.temp_max_c = s.temp_max_c, t.temp_moy_c = s.temp_moy_c,
    t.vent_max_kmh = s.vent_max_kmh, t.nb_observations = s.nb_observations, t.computed_at = SYSTIMESTAMP
WHEN NOT MATCHED THEN INSERT
    (jour, latitude, longitude, temp_min_c, temp_max_c, temp_moy_c, vent_max_kmh, nb_observations)
    VALUES (s.jour, s.latitude, s.longitude, s.temp_min_c, s.temp_max_c, s.temp_moy_c, s.vent_max_kmh, s.nb_observations)
