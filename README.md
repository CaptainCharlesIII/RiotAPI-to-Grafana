# Riot API → Postgres (for Grafana)

## Files
| File | What it does |
|---|---|
| `setup_postgres.py` | Creates the `riot_stats` database, all tables and views, and loads rune names. Safe to re-run. |
| `riot_to_db_postgres.py` | **The script you run.** Menu to add / refresh / remove players. |
| `riot_api_wrapper.py` | Calls the Riot API (key from `.env`) and Data Dragon (rune names and icons). |
| `db_schema.py` | **NEW:** The only place tables and columns are defined. Both scripts use it. |
| `match_parser.py` | **NEW:** Turns raw match and timeline JSON into one `matches` row. |

`.env` needs `RIOT_API_KEY=...` and `POSTGRES_PASSWORD=...`

## Workflow (same as before)
1. `python setup_postgres.py` (first time only. Running it again is harmless.)
2. `python riot_to_db_postgres.py`, then choose **Add player** or **Refresh**.

Each time `riot_to_db_postgres.py` starts, it automatically:
- adds any missing columns to your existing tables (your data is kept)
- refreshes the `runes` lookup table from the latest patch

## What a refresh does
1. Pulls new matches since `SEASON_START`.
2. **Backfill:** finds this player's stored matches that came from an older version of the script (`data_version` is NULL or older than `PARSER_VERSION`) and fills in runes, vision and 15-minute stats.
3. Updates ranked stats.

The first refresh after this update backfills every match you already have. It makes about 2 API calls per match, so with a personal key, roughly 1,000 matches takes about 40 minutes. Each match is saved as soon as it's done, so you can stop the script (Ctrl+C) and the next refresh continues where it left off.

**Adding new fields later:** add the column to `MATCH_COLUMNS` in `db_schema.py`, set it in `match_parser.py`, and bump `PARSER_VERSION`. The next refresh backfills it for you.

## Tables and views
- `summoners`, `ranked_stats`: same as before
- `matches`: one row per (match, player). New columns:
  - Runes: `primary_keystone`, `primary_rune1-3`, `secondary_rune1-2`, `stat_rune1-3`, plus the two tree IDs
  - End of game: `vision_score`, `wards_placed`, `wards_killed`, `control_wards_placed`, `turret_plates_taken`, `solo_kills`, `team_position`
  - **At 15:00:** `gold_15`, `cs_15`, `xp_15`, `level_15`, `damage_15`, `damage_taken_15`, `kills_15`, `deaths_15`, `assists_15`, `kda_15`, `wards_placed_15`, `wards_killed_15`, `control_wards_15`
  - **Lane opponent at 15:00:** `opp_gold_15`, `opp_cs_15`, `opp_xp_15`, `opp_level_15`, `opp_damage_15`
  - **Differences at 15:00** (positive means you're ahead): `gold_diff_15`, `cs_diff_15`, `xp_diff_15`, `damage_diff_15`
  - 15-minute columns are NULL for games shorter than 15 minutes, Arena games, and (for the opponent/diff columns) games with no lane opponent, such as ARAM.
- `runes`: rune_id → name, icon URL, tree, type (tree / keystone / minor / shard)
- `match_runes` (view): every match with rune **names** instead of IDs

> Riot's timeline has no "vision score at 15 minutes" (vision score only exists at the end of the game).
> For early vision, use `wards_placed_15`, `wards_killed_15` and `control_wards_15`. Full-game vision is in `vision_score`.

## Example Grafana queries
```sql
-- Average laning stats by champion (ranked solo)
SELECT champion, COUNT(*) AS games,
       ROUND(AVG(gold_diff_15)) AS avg_gold_diff_15,
       ROUND(AVG(cs_diff_15), 1) AS avg_cs_diff_15,
       ROUND(AVG(kda_15)::numeric, 2) AS avg_kda_15
FROM matches
WHERE summoner_name = '$player' AND queue_id = 420 AND gold_15 IS NOT NULL
GROUP BY champion ORDER BY games DESC;

-- Gold diff @15 over time
SELECT game_date AS time, gold_diff_15
FROM matches
WHERE summoner_name = '$player' AND $__timeFilter(game_date) AND gold_diff_15 IS NOT NULL
ORDER BY game_date;

-- Keystone win rates
SELECT primary_keystone_name, COUNT(*) AS games,
       ROUND(100.0 * AVG(win::int), 1) AS win_rate
FROM match_runes
WHERE summoner_name = '$player'
GROUP BY primary_keystone_name ORDER BY games DESC;

-- Win rate when ahead vs behind at 15
SELECT CASE WHEN gold_diff_15 > 0 THEN 'Ahead @15' ELSE 'Behind/even @15' END AS state,
       COUNT(*) AS games, ROUND(100.0 * AVG(win::int), 1) AS win_rate
FROM matches
WHERE summoner_name = '$player' AND gold_diff_15 IS NOT NULL
GROUP BY 1;
```
