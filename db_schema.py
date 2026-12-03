# db_schema.py
"""
Single source of truth for the database layout.

Both setup_postgres.py and riot_to_db_postgres.py call ensure_schema(), so the
two scripts can never drift apart again. ensure_schema() is safe to run any
number of times: it creates missing tables, adds missing columns to existing
tables (your existing data is kept), and rebuilds the helper views.
"""
import os
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()

POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD')
if not POSTGRES_PASSWORD:
    raise ValueError("POSTGRES_PASSWORD not found in .env file!")

DB_CONFIG = {
    'host': 'localhost',
    'database': 'riot_stats',
    'user': 'postgres',
    'password': POSTGRES_PASSWORD
}


def get_connection(database=None):
    config = dict(DB_CONFIG)
    if database:
        config['database'] = database
    return psycopg2.connect(**config)


# ==========================================
# matches table - every column, in order
# ==========================================
MATCH_COLUMNS = [
    # --- core (original) ---
    ('match_id', 'TEXT'),
    ('puuid', 'TEXT'),
    ('summoner_name', 'TEXT'),
    ('game_date', 'TIMESTAMP'),
    ('champion', 'TEXT'),
    ('kills', 'INTEGER'),
    ('deaths', 'INTEGER'),
    ('assists', 'INTEGER'),
    ('kda', 'REAL'),
    ('win', 'BOOLEAN'),
    ('game_mode', 'TEXT'),
    ('queue_id', 'INTEGER'),
    ('total_damage', 'INTEGER'),
    ('gold_earned', 'INTEGER'),
    ('cs', 'INTEGER'),
    ('game_duration', 'INTEGER'),
    ('game_duration_seconds', 'INTEGER'),
    ('lane', 'TEXT'),
    ('role', 'TEXT'),
    ('enemy_champion', 'TEXT'),
    # --- team comps ---
    ('ally1', 'TEXT'), ('ally2', 'TEXT'), ('ally3', 'TEXT'), ('ally4', 'TEXT'),
    ('enemy1', 'TEXT'), ('enemy2', 'TEXT'), ('enemy3', 'TEXT'), ('enemy4', 'TEXT'), ('enemy5', 'TEXT'),
    # --- items / spells ---
    ('item0', 'INTEGER'), ('item1', 'INTEGER'), ('item2', 'INTEGER'), ('item3', 'INTEGER'),
    ('item4', 'INTEGER'), ('item5', 'INTEGER'), ('item6', 'INTEGER'),
    ('summoner1_id', 'INTEGER'), ('summoner2_id', 'INTEGER'),
    # --- runes ---
    ('primary_rune_tree', 'INTEGER'),
    ('primary_keystone', 'INTEGER'),
    ('primary_rune1', 'INTEGER'),
    ('primary_rune2', 'INTEGER'),
    ('primary_rune3', 'INTEGER'),
    ('secondary_rune_tree', 'INTEGER'),
    ('secondary_rune1', 'INTEGER'),
    ('secondary_rune2', 'INTEGER'),
    ('stat_rune1', 'INTEGER'),
    ('stat_rune2', 'INTEGER'),
    ('stat_rune3', 'INTEGER'),
    # --- NEW: position + end-of-game vision ---
    ('team_position', 'TEXT'),
    ('vision_score', 'INTEGER'),
    ('wards_placed', 'INTEGER'),
    ('wards_killed', 'INTEGER'),
    ('control_wards_placed', 'INTEGER'),
    ('turret_plates_taken', 'INTEGER'),
    ('solo_kills', 'INTEGER'),
    # --- NEW: stats at 15:00 (from the match timeline) ---
    ('gold_15', 'INTEGER'),
    ('cs_15', 'INTEGER'),
    ('xp_15', 'INTEGER'),
    ('level_15', 'INTEGER'),
    ('damage_15', 'INTEGER'),
    ('damage_taken_15', 'INTEGER'),
    ('kills_15', 'INTEGER'),
    ('deaths_15', 'INTEGER'),
    ('assists_15', 'INTEGER'),
    ('kda_15', 'REAL'),
    ('wards_placed_15', 'INTEGER'),
    ('wards_killed_15', 'INTEGER'),
    ('control_wards_15', 'INTEGER'),
    # --- NEW: lane opponent at 15:00 + differences (positive = you're ahead) ---
    ('opp_gold_15', 'INTEGER'),
    ('opp_cs_15', 'INTEGER'),
    ('opp_xp_15', 'INTEGER'),
    ('opp_level_15', 'INTEGER'),
    ('opp_damage_15', 'INTEGER'),
    ('gold_diff_15', 'INTEGER'),
    ('cs_diff_15', 'INTEGER'),
    ('xp_diff_15', 'INTEGER'),
    ('damage_diff_15', 'INTEGER'),
    # --- bookkeeping: which parser version filled this row (NULL = needs refresh) ---
    ('data_version', 'INTEGER'),
]
MATCH_COLUMN_NAMES = [name for name, _ in MATCH_COLUMNS]

RUNE_COLUMNS = [
    ('rune_id', 'INTEGER PRIMARY KEY'),
    ('rune_name', 'TEXT'),
    ('rune_image', 'TEXT'),
    ('rune_tree', 'TEXT'),
    # NEW columns
    ('rune_key', 'TEXT'),
    ('rune_tree_id', 'INTEGER'),
    ('rune_type', 'TEXT'),       # tree / keystone / minor / shard
    ('rune_slot', 'INTEGER'),    # 0 = keystone row, 1-3 = minor rune rows
    ('short_desc', 'TEXT'),
]


def _create_and_migrate(cursor, table, columns, extra=''):
    """CREATE TABLE IF NOT EXISTS, then ADD COLUMN IF NOT EXISTS for every column."""
    col_sql = ',\n'.join(f'    {name} {ctype}' for name, ctype in columns)
    cursor.execute(f'CREATE TABLE IF NOT EXISTS {table} (\n{col_sql}{extra}\n)')
    for name, ctype in columns:
        ctype = ctype.replace(' PRIMARY KEY', '')
        cursor.execute(f'ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {name} {ctype}')


def ensure_schema(conn, verbose=False):
    """Create / migrate every table, index and view. Safe to run repeatedly."""
    cursor = conn.cursor()

    _create_and_migrate(cursor, 'summoners', [
        ('puuid', 'TEXT PRIMARY KEY'),
        ('summoner_name', 'TEXT'),
        ('summoner_tag', 'TEXT'),
        ('summoner_region', 'TEXT'),
        ('summoner_level', 'INTEGER'),
        ('last_updated', 'TIMESTAMP'),
    ])
    if verbose: print("Table 'summoners' ready")

    _create_and_migrate(cursor, 'runes', RUNE_COLUMNS)
    if verbose: print("Table 'runes' ready")

    _create_and_migrate(cursor, 'matches', MATCH_COLUMNS, extra=',\n    PRIMARY KEY (match_id, puuid)')
    if verbose: print("Table 'matches' ready")

    _create_and_migrate(cursor, 'ranked_stats', [
        ('puuid', 'TEXT'),
        ('summoner_name', 'TEXT'),
        ('queue_type', 'TEXT'),
        ('tier', 'TEXT'),
        ('rank', 'TEXT'),
        ('lp', 'INTEGER'),
        ('wins', 'INTEGER'),
        ('losses', 'INTEGER'),
        ('timestamp', 'TIMESTAMP'),
    ])
    if verbose: print("Table 'ranked_stats' ready")

    # Indexes
    for idx, table, col in [
        ('idx_matches_puuid', 'matches', 'puuid'),
        ('idx_matches_summoner_name', 'matches', 'summoner_name'),
        ('idx_matches_game_date', 'matches', 'game_date'),
        ('idx_matches_game_mode', 'matches', 'game_mode'),
        ('idx_matches_queue_id', 'matches', 'queue_id'),
        ('idx_matches_data_version', 'matches', 'data_version'),
        ('idx_ranked_puuid', 'ranked_stats', 'puuid'),
        ('idx_ranked_summoner_name', 'ranked_stats', 'summoner_name'),
        ('idx_ranked_queue_type', 'ranked_stats', 'queue_type'),
    ]:
        cursor.execute(f'CREATE INDEX IF NOT EXISTS {idx} ON {table}({col})')
    if verbose: print("Indexes ready")

    # View: every match with rune NAMES + icons instead of IDs (handy for Grafana)
    rune_cols = ['primary_rune_tree', 'primary_keystone', 'primary_rune1', 'primary_rune2',
                 'primary_rune3', 'secondary_rune_tree', 'secondary_rune1', 'secondary_rune2',
                 'stat_rune1', 'stat_rune2', 'stat_rune3']
    selects = ',\n'.join(
        f'    r{i}.rune_name AS {c}_name' + (f',\n    r{i}.rune_image AS {c}_image' if c == 'primary_keystone' else '')
        for i, c in enumerate(rune_cols))
    joins = '\n'.join(f'LEFT JOIN runes r{i} ON r{i}.rune_id = m.{c}' for i, c in enumerate(rune_cols))
    cursor.execute('DROP VIEW IF EXISTS match_runes')
    cursor.execute(f'''
CREATE VIEW match_runes AS
SELECT
    m.match_id, m.puuid, m.summoner_name, m.game_date, m.champion, m.win,
    m.queue_id, m.game_mode, m.team_position,
{selects}
FROM matches m
{joins}
''')
    if verbose: print("View 'match_runes' ready")

    conn.commit()
    cursor.close()


# ==========================================
# Writing rows
# ==========================================
def upsert_match_rows(conn, rows):
    """
    Insert match rows; if (match_id, puuid) already exists, overwrite it with the
    fresh data. This is what lets refreshes backfill new columns on old matches.
    """
    if not rows:
        return 0
    cols = MATCH_COLUMN_NAMES
    updates = ', '.join(f'{c} = EXCLUDED.{c}' for c in cols if c not in ('match_id', 'puuid'))
    query = f'''
        INSERT INTO matches ({', '.join(cols)}) VALUES %s
        ON CONFLICT (match_id, puuid) DO UPDATE SET {updates}
    '''
    values = [tuple(row.get(c) for c in cols) for row in rows]
    cursor = conn.cursor()
    execute_values(cursor, query, values)
    conn.commit()
    cursor.close()
    return len(rows)


def sync_rune_reference(conn, verbose=True, max_versions=60):
    """
    Fill the `runes` lookup table from Riot's Data Dragon.
    Loads the latest patch, then walks back through older patches only if your
    matches use rune IDs that no longer exist (e.g. runes removed mid-season).
    """
    from riot_api_wrapper import get_ddragon_versions, get_rune_reference

    cols = [name for name, _ in RUNE_COLUMNS]
    upsert = f'''
        INSERT INTO runes ({', '.join(cols)}) VALUES %s
        ON CONFLICT (rune_id) DO {{action}}
    '''
    update_set = 'UPDATE SET ' + ', '.join(f'{c} = EXCLUDED.{c}' for c in cols if c != 'rune_id')

    def missing_rune_ids(cursor):
        cursor.execute('''
            SELECT DISTINCT id FROM (
                SELECT unnest(ARRAY[primary_rune_tree, primary_keystone, primary_rune1, primary_rune2,
                                    primary_rune3, secondary_rune_tree, secondary_rune1, secondary_rune2,
                                    stat_rune1, stat_rune2, stat_rune3]) AS id
                FROM matches
            ) ids
            WHERE id IS NOT NULL AND id <> 0
              AND id NOT IN (SELECT rune_id FROM runes)
        ''')
        return {r[0] for r in cursor.fetchall()}

    cursor = conn.cursor()
    versions = get_ddragon_versions()

    # Latest patch: overwrite so names/descriptions stay current
    rows = get_rune_reference(versions[0])
    execute_values(cursor, upsert.format(action=update_set), [tuple(r[c] for c in cols) for r in rows])
    conn.commit()

    # Older patches: only add IDs we don't know yet
    missing = missing_rune_ids(cursor)
    checked = 1
    while missing and checked < min(len(versions), max_versions):
        rows = [r for r in get_rune_reference(versions[checked]) if r['rune_id'] in missing]
        if rows:
            execute_values(cursor, upsert.format(action='NOTHING'), [tuple(r[c] for c in cols) for r in rows])
            conn.commit()
            missing = missing_rune_ids(cursor)
        checked += 1

    cursor.execute('SELECT COUNT(*) FROM runes')
    total = cursor.fetchone()[0]
    cursor.close()
    if verbose:
        msg = f"Rune reference loaded ({total} runes, patch {versions[0]})"
        if missing:
            msg += f" - {len(missing)} rune IDs still unknown: {sorted(missing)}"
        print(msg)
    return total
