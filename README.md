# m1-ingestion – séance 4 : le pipeline orchestré par Airflow

Le pipeline des TP 1 à 3 (Open-Meteo + PostgreSQL → staging → integration → mart) tourne chaque jour dans Airflow,
via le DAG `dags/pipeline_meteo.py`. Chaque tâche lit son **intervalle logique** (`data_interval_start` / `end`),
jamais l'heure courante. On peut donc rejouer n'importe quel jour, sans doublon.

## Arborescence

```
m1-ingestion/
├── dags/pipeline_meteo.py              le DAG : QUAND et DANS QUEL ORDRE (aucune logique métier)
├── ingest/
│   ├── intervalle.py                   vérifie [start, end[ et le passe en UTC
│   ├── meteo_hourly.py                 Open-Meteo pour UNE date (start_date / end_date)
│   ├── pg_commandes.py                 PostgreSQL : fetch_between(start, end) + fetch_since(watermark)
│   ├── orchestrable.py                 étapes appelées par le DAG : extraire, valider, charger_staging
│   ├── alertes.py                      callback d'échec -> data/alertes.log
│   ├── db.py, http.py, store.py,       code des séances 1 à 3 (inchangé)
│   └── validate.py, meteo.py, quality_report.py
├── transform/
│   ├── integration_meteo_intervalle.sql   MERGE staging -> integration, filtré sur [:debut, :fin[
│   ├── mart_temperature_intervalle.sql    MERGE integration -> mart, filtré sur [:debut, :fin[
│   ├── orchestrable.py                 integration(), mart(), rapport() avec l'intervalle
│   └── run.py, *.sql (séance 3)        inchangés
└── tests/                              18 tests, sans Airflow*, sans réseau ni base
```
\* `test_dag_import.py` vérifie le DAG si Airflow est installé ; sinon il est ignoré.

## Lancer

Dans le dossier `airflow/` (compose de la séance 4), trois ajouts au bloc `x-airflow-common` :

```yaml
  environment:
    _PIP_ADDITIONAL_REQUIREMENTS: ${_PIP_ADDITIONAL_REQUIREMENTS:-oracledb requests pydantic python-dotenv psycopg[binary]}
    PG_DSN: ${PG_DSN}                      # défini dans airflow/.env, jamais dans Git
    AIRFLOW_VAR_METEO_CONFIG: '{"lieux": {"paris": [48.85, 2.35], "lyon": [45.76, 4.84], "marseille": [43.30, 5.37]}}'
  volumes:
    - ../m1-ingestion/dags:/opt/airflow/dags/m1
```

Dans `airflow/.env` (non commité) :
`PG_DSN=postgresql://<utilisateur>:<mot_de_passe>@host.docker.internal:5432/shop`

```
docker compose up airflow-init && docker compose up -d
```

Variables Airflow utilisées : `meteo_config` (liste des lieux, JSON) et `simulate_failure` (`true` / `false`).
Les identifiants restent dans l'environnement du compose, jamais dans le DAG ni dans Git.

Tests : `python -m pytest -q`

## Le graphe

```
oracle_disponible ─┬─> extraire_meteo (x lieux) ─> valider (x lieux) ─┐
lieux ─────────────┘                                                    ├─> charger_staging ─> y_a_t_il_des_donnees ?
oracle_disponible ───> extraire_commandes ───────> valider_commandes ──┘        ├─> transformer_integration ─> construire_mart ─┐
                                                                                 └─> rien_a_charger ─────────────────────────────┴─> rapport
```
> Capture de la vue Graph : `docs/graph.png` *(à ajouter)*

- **Mapping dynamique** : une tâche `extraire_meteo` par lieu de la Variable `meteo_config`.
- **Branchement** : s'il n'y a aucune ligne nouvelle en staging, on saute integration et mart.
- **Jonction** : `rapport` a `trigger_rule="none_failed_min_one_success"`. Sans ça, il serait sauté quand une branche est sautée.
- **XCom** ne transporte que des chemins (`/opt/airflow/data/raw/...json`) et des compteurs. Les données passent par les fichiers et le staging.

## Partie 1 – Connecteurs orchestrables

| Source | Paramètre | Rejouable ? |
| --- | --- | --- |
| Open-Meteo | `start_date` / `end_date` = jour de `data_interval_start` | Oui : demander « le 5 décembre » redonne le 5 décembre |
| PostgreSQL `commandes` | `WHERE updated_at >= :start AND updated_at < :end` | Oui, mais on ne voit que la **dernière version** de chaque commande (voir la question plus bas) |

Le watermark (`fetch_since` + table `checkpoints`) reste pour un lancement à la main. Le DAG et le backfill utilisent l'intervalle.

Tests qui le prouvent : `test_fetch_between_envoie_l_intervalle_demande`, `test_extraire_meteo_demande_le_jour_de_l_intervalle`,
`test_une_journee_donne_une_ligne_par_heure`.

## Fiabilité : valeurs choisies et pourquoi

| Paramètre | Valeur | Pourquoi |
| --- | --- | --- |
| `retries` | 3 | Une coupure passagère (réseau, redémarrage d'Oracle) dure rarement plus de quelques minutes. 10 retries retarderaient l'alerte de près d'une heure pour une vraie panne. |
| `retry_delay` + `retry_exponential_backoff` | 30 s, puis environ 60 s et 120 s | On laisse à la source le temps de revenir, sans l'inonder de requêtes. |
| `max_retry_delay` | 10 min | Plafond : le backoff ne grandit pas sans fin. |
| `execution_timeout` | 10 min | Une journée = 3 lieux × 24 h + les commandes du jour : quelques secondes en temps normal. Au-delà de 10 min, la tâche est bloquée, pas en train de travailler. |
| `on_failure_callback` | `ecrire_alerte` | Dans `default_args`, donc appelé pour chaque tâche, seulement après le dernier retry. |
| Sensor `oracle_disponible` | `mode="reschedule"`, poke 30 s, timeout 10 min | Il libère le worker entre deux essais. Après 10 min, on considère que la base est vraiment absente. |
| `dagrun_timeout` | 1 h | Pire cas des tâches avec retries, environ 30 min. Au-delà, un run bloque celui du lendemain. |
| `max_active_runs` | 1 | Deux runs (par exemple pendant un backfill) n'écrivent jamais en même temps dans le staging. |

Deux niveaux de retry : `ingest/http.py` réessaie déjà les erreurs HTTP en quelques secondes (micro-coupures).
Les retries Airflow couvrent les pannes plus longues : base arrêtée, réseau coupé.

## Partie 3 – Démonstrations

### 3.1 Run nominal
- Trigger manuel → tout vert. *(capture `docs/run_nominal.png` + ligne `RAPPORT {...}` des logs de `rapport`)*
- Clear sur `charger_staging` (avec l'aval) → `inseres: 0`, branche `rien_a_charger`. *(capture)*
  C'est normal : chaque objet a déjà son `payload_hash` en staging, la contrainte UNIQUE compte des doublons.

### 3.2 Panne
Comportement attendu (Variable `simulate_failure=true`, `docker stop m1-postgres` ou réseau coupé) :
1. Logs : `up_for_retry`, puis des délais croissants (environ 30 s, 60 s, 120 s).
2. Après le 4e essai : `failed`, avec une ligne dans `data/alertes.log`.
3. L'aval passe en `upstream_failed`.
4. On corrige (`simulate_failure=false`, `docker start m1-postgres`…), on fait **Clear** sur la tâche échouée, et le run repart.
   Dans les logs d'extraction, la date est celle du run (par exemple `2026-12-16`), pas celle de la reprise.

*(coller ici les lignes de logs et le contenu de `alertes.log`)*

### 3.3 Backfill
```
docker compose run --rm airflow-cli airflow backfill create --dag-id pipeline_meteo --from-date <J-7> --to-date <J-1>
```
Requête à lancer avant le backfill, après, puis après la relance :
```sql
SELECT TRUNC(CAST(observed_at AT TIME ZONE 'UTC' AS DATE)) AS jour, COUNT(*) FROM integration.meteo GROUP BY 1 ORDER BY 1;
SELECT jour, COUNT(*) FROM mart.temperature_jour GROUP BY jour ORDER BY jour;
```
Attendu : 72 lignes par jour en integration (3 lieux × 24 h), 3 par jour en mart. **La relance ne change aucun count.**

| | integration (total) | mart (total) |
| --- | --- | --- |
| Avant | … | … |
| Après backfill | … | … |
| Après relance | … | … |

Pourquoi zéro doublon : staging → `UNIQUE (source, external_id, payload_hash)`, integration → MERGE sur
`(latitude, longitude, observed_at)`, mart → MERGE sur `(jour, latitude, longitude)`. Et aucune tâche ne lit `now()`.

### Question PostgreSQL
*Le backfill du 5 décembre relit `updated_at` entre le 5 et le 6. Une commande est créée le 5 et modifiée le 8.*

- **Dans quel run arrive-t-elle ?** Dans le run du **8**. PostgreSQL ne garde que la dernière version de la ligne :
  son `updated_at` vaut maintenant le 8. Le backfill du 5, lancé après le 8, ne la voit donc plus.
- **Dans les deux ?** Seulement si le run du 5 a tourné **avant** la modification, comme le run quotidien du 6 à 00:00.
  Il a alors chargé la version du 5, et le run du 8 charge la version du 8. Ce sont deux lignes différentes en staging
  (`commandes_raw` garde une ligne par version, avec un `payload_hash` différent). Un backfill fait plus tard ne
  retrouve pas la version du 5 : **on ne peut rejouer que ce qui a été stocké en staging.**
- **En integration, combien de lignes ?** **Une seule.** Le MERGE se fait sur la clé métier (l'id de la commande).
  Il garde la version la plus récente (`updated_at` le plus grand), même si les runs passent dans le désordre (backfill du 5 après le run du 8).

## Runbook – « le DAG a échoué cette nuit, que faire ? »

1. **Où regarder**
   - `data/alertes.log` : quelle tâche, quel run, quelle exception.
   - Interface Airflow → `pipeline_meteo` → le run en rouge → la tâche `failed` → Logs (les 4 essais).
   - `docker compose ps` : tous les conteneurs `healthy` ? `docker ps` : `oracle-free` et `m1-postgres` tournent ?
2. **Trouver la cause**
   - `ORA-…` / sensor en timeout → Oracle arrêté : `docker start oracle-free`.
   - `connection refused` sur PostgreSQL → `docker start m1-postgres`.
   - `HTTP 5xx` / timeout réseau → API ou réseau : réessayer plus tard.
   - `PermanentError HTTP 4xx` → c'est notre erreur (paramètre, URL) : corriger le code d'abord.
   - `Panne simulée` → remettre la Variable `simulate_failure` à `false`.
3. **Relancer** : une fois la cause corrigée, faire **Clear** sur la tâche échouée, avec l'aval coché.
   Le run reprend avec **son** intervalle logique. C'est sans danger : tout est idempotent.
   Plusieurs jours manqués : `airflow backfill create --from-date … --to-date …`.
4. **Quand NE PAS relancer**
   - La cause n'est pas corrigée : on refait seulement les 4 essais.
   - Erreur 4xx ou erreur de code : relancer ne change rien.
   - Une tâche est encore `running` ou un backfill est en cours (`max_active_runs=1`) : attendre.
   - Des rejets anormaux (taux de rejet élevé dans `python -m ingest.quality_report meteo`) : comprendre avant de recharger.
5. **Après** : vérifier le `RAPPORT` (72 lignes par jour en integration, 3 en mart), puis noter l'incident.
