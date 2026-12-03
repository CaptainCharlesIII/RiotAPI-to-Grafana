# riot_to_db_postgres.py
import psycopg2
import pandas as pd
import time
import os
import sys
from sqlalchemy import create_engine, URL
from datetime import datetime

from riot_api_wrapper import (get_summoner, get_match_history, get_match_details,
                              get_match_timeline, get_ranked_stats, get_match_routing)
from db_schema import DB_CONFIG, get_connection, ensure_schema, upsert_match_rows, sync_rune_reference
from match_parser import build_match_row, needs_timeline, PARSER_VERSION

# Only matches from this date on are pulled (2026 season start)
SEASON_START = datetime(2026, 1, 8)

# Max matches to pull per player from the season
MAX_MATCHES = 1000

# "postgresql+psycopg2" is explicit because newer SQLAlchemy defaults to psycopg 3.
# URL.create also handles special characters in the password safely.
engine = create_engine(URL.create(
    "postgresql+psycopg2",
    username=DB_CONFIG['user'],
    password=DB_CONFIG['password'],
    host=DB_CONFIG['host'],
    database=DB_CONFIG['database'],
))


def init_database():
    """Create / migrate tables (adds any new columns) and refresh rune names."""
    conn = get_connection()
    ensure_schema(conn)
    try:
        sync_rune_reference(conn)
    except Exception as e:
        print(f"Could not refresh rune reference data (continuing anyway): {e}")
    conn.close()


def get_all_tracked_players():
    """Get list of all tracked summoners, with how many games each has stored"""
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute('''
        SELECT s.summoner_name, s.summoner_tag, s.summoner_region, s.summoner_level, s.last_updated,
               COUNT(m.match_id) AS game_count
        FROM summoners s
        LEFT JOIN matches m ON m.puuid = s.puuid
        GROUP BY s.puuid, s.summoner_name, s.summoner_tag, s.summoner_region, s.summoner_level, s.last_updated
        ORDER BY s.summoner_name
    ''')
    players = cursor.fetchall()
    cursor.close()
    conn.close()
    return players


def get_unique_match_count():
    """Distinct matches across all tracked players (shared games counted once)"""
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute('SELECT COUNT(DISTINCT m.match_id) FROM matches m JOIN summoners s ON s.puuid = m.puuid')
    count = cursor.fetchone()[0]
    cursor.close()
    conn.close()
    return count


def print_player_list(players, numbered=True, detailed=False):
    """Print tracked players with their game counts, plus a total line"""
    total = sum(p[5] for p in players)
    name_w = max([len('Name')] + [len(f"{p[0]}#{p[1]}") for p in players]) + 2
    num_w = len(f"{len(players)}.") + 1 if numbered else 0
    games_w = max(len('Games'), len(f"{total:,}"))

    def fmt(num, name, region, level, games, updated=''):
        line = f"{num:<{num_w}}{name:<{name_w}}{region:<8}{level:<7}{games:>{games_w}}"
        return line + (f"   {updated}" if detailed else '')

    lines = [fmt(f"{i}." if numbered else '', f"{pname}#{ptag}", pregion or '',
                 '' if plevel is None else str(plevel), f"{games:,}",
                 pupdated.strftime('%Y-%m-%d %H:%M') if pupdated else 'Never')
             for i, (pname, ptag, pregion, plevel, pupdated, games) in enumerate(players, 1)]
    header = fmt('', 'Name', 'Region', 'Level', 'Games', 'Last Updated')
    total_line = fmt('', 'TOTAL', '', '', f"{total:,}").rstrip()

    unique = get_unique_match_count()
    if unique != total:
        total_line += f"   ({unique:,} unique - some games are shared between players)"

    divider = '-' * max(len(l) for l in [header] + lines)
    print(header)
    print(divider)
    for line in lines:
        print(line)
    print(divider)
    print(total_line)


def remove_player(name, tag):
    """Remove a player and all their data"""
    conn = get_connection()
    cursor = conn.cursor()

    cursor.execute('SELECT puuid FROM summoners WHERE summoner_name = %s AND summoner_tag = %s', (name, tag))
    result = cursor.fetchone()

    if result:
        puuid = result[0]
        cursor.execute('DELETE FROM matches WHERE puuid = %s', (puuid,))
        cursor.execute('DELETE FROM ranked_stats WHERE puuid = %s', (puuid,))
        cursor.execute('DELETE FROM summoners WHERE puuid = %s', (puuid,))
        conn.commit()
        print(f"Deleted all data for {name}#{tag}")
    else:
        print(f"Player {name}#{tag} not found in database")

    cursor.close()
    conn.close()


def fetch_and_store_matches(match_ids, puuid, display_name, match_region, label):
    """
    Fetch details (+ timeline when the game reached 15:00) for each match and
    upsert it. Each match is saved as soon as it is processed, so stopping the
    script part-way keeps everything done so far.
    """
    if not match_ids:
        return 0

    conn = get_connection()
    stored = 0
    incomplete = 0
    total = len(match_ids)
    try:
        for i, match_id in enumerate(match_ids, 1):
            print(f"  {label}: match {i}/{total} ({round(i/total*100)}%)...      ", end='\r')
            try:
                data = get_match_details(match_id, match_region)
                if not data:
                    continue

                timeline = None
                if needs_timeline(data['info']):
                    time.sleep(0.5)
                    timeline = get_match_timeline(match_id, match_region)

                row = build_match_row(match_id, data, puuid, display_name, timeline)
                if row:
                    upsert_match_rows(conn, [row])
                    stored += 1
                    if row['data_version'] is None:
                        incomplete += 1
            except Exception as e:
                conn.rollback()
                print(f"\n  Skipped {match_id}: {type(e).__name__}: {e}")
            time.sleep(0.5)
    finally:
        conn.close()

    print(f"\n  {label}: stored {stored} matches", end='')
    if incomplete:
        print(f" ({incomplete} missing timeline data - will retry next refresh)", end='')
    print()
    return stored


def update_summoner_data(name, tag, region='na1'):
    """Fetch and store summoner data (without clearing old data)"""

    match_region = get_match_routing(region)

    # Get summoner info
    summoner = get_summoner(name, tag, region)
    if not summoner:
        print(f"Could not find {name}#{tag}")
        return

    puuid = summoner['puuid']
    display_name = f"{name}#{tag}"

    # Update summoner info (upsert)
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute('''
        INSERT INTO summoners (puuid, summoner_name, summoner_tag, summoner_region, summoner_level, last_updated)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (puuid)
        DO UPDATE SET
            summoner_level = EXCLUDED.summoner_level,
            summoner_region = EXCLUDED.summoner_region,
            last_updated = EXCLUDED.last_updated
    ''', (puuid, name, tag, region, summoner['summonerLevel'], datetime.now()))
    conn.commit()

    # Existing matches for this player, and which of them are outdated
    # (stored by an older version of the script -> missing runes / 15-min stats)
    cursor.execute('''
        SELECT match_id, (data_version IS NULL OR data_version < %s) AS outdated
        FROM matches WHERE puuid = %s
        ORDER BY game_date DESC
    ''', (PARSER_VERSION, puuid))
    rows = cursor.fetchall()
    cursor.close()
    conn.close()
    existing_matches = {match_id for match_id, _ in rows}
    outdated_matches = [match_id for match_id, outdated in rows if outdated]

    # Get match history
    print(f"Fetching matches for {name}#{tag}...")
    season_start_epoch = int(SEASON_START.timestamp())
    match_ids = get_match_history(puuid, match_region, count=MAX_MATCHES, start_time=season_start_epoch)
    print(f"Found {len(match_ids)} total matches this season")

    # 1) New matches
    new_match_ids = [m for m in match_ids if m not in existing_matches]
    if not new_match_ids:
        print(f"No new matches to add for {name}#{tag}")
    else:
        print(f"Found {len(new_match_ids)} new matches (skipping {len(match_ids) - len(new_match_ids)} existing)")
        fetch_and_store_matches(new_match_ids, puuid, display_name, match_region, "New")

    # 2) Backfill: existing matches missing runes / laning stats
    if outdated_matches:
        print(f"Updating {len(outdated_matches)} older matches with runes + 15-minute stats "
              f"(one-time; ~2 API calls per match, safe to stop and resume later)")
        fetch_and_store_matches(outdated_matches, puuid, display_name, match_region, "Backfill")

    # Get ranked stats
    try:
        ranked = get_ranked_stats(puuid, region)

        # Delete old ranked stats for this player
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute('DELETE FROM ranked_stats WHERE puuid = %s', (puuid,))
        conn.commit()
        cursor.close()
        conn.close()

        if ranked:
            ranked_data = []
            for queue in ranked:
                ranked_data.append({
                    'puuid': puuid,
                    'summoner_name': display_name,
                    'queue_type': queue['queueType'],
                    'tier': queue['tier'],
                    'rank': queue['rank'],
                    'lp': queue['leaguePoints'],
                    'wins': queue['wins'],
                    'losses': queue['losses'],
                    'timestamp': datetime.now()
                })

            pd.DataFrame(ranked_data).to_sql('ranked_stats', engine, if_exists='append', index=False, method='multi')
            print(f"Stored ranked stats: {ranked_data[0]['tier']} {ranked_data[0]['rank']} {ranked_data[0]['lp']} LP")
        else:
            # Store unranked status
            unranked_data = [{
                'puuid': puuid,
                'summoner_name': display_name,
                'queue_type': 'RANKED_SOLO_5x5',
                'tier': 'UNRANKED',
                'rank': '',
                'lp': 0,
                'wins': 0,
                'losses': 0,
                'timestamp': datetime.now()
            }]

            pd.DataFrame(unranked_data).to_sql('ranked_stats', engine, if_exists='append', index=False, method='multi')
            print("Stored as UNRANKED")

    except Exception as e:
        print(f"Ranked stats error: {e}")

    print(f"Done updating {name}#{tag}!")


def get_region_choice():
    """Display region menu and return choice"""
    print("\nSelect region:")
    print("  1. NA (North America)")
    print("  2. EUW (Europe West)")
    print("  3. EUNE (Europe Nordic & East)")
    print("  4. KR (Korea)")
    print("  5. JP (Japan)")
    print("  6. BR (Brazil)")
    print("  7. LAN (Latin America North)")
    print("  8. LAS (Latin America South)")
    print("  9. OCE (Oceania)")
    print("  10. TR (Turkey)")
    print("  11. RU (Russia)")
    
    region_choice = input("Enter number (1-11): ").strip()
    
    region_map = {
        '1': 'na1',
        '2': 'euw1',
        '3': 'eun1',
        '4': 'kr',
        '5': 'jp1',
        '6': 'br1',
        '7': 'la1',
        '8': 'la2',
        '9': 'oc1',
        '10': 'tr1',
        '11': 'ru'
    }
    
    return region_map.get(region_choice, 'na1')


if __name__ == "__main__":
    try:
        init_database()
        
        while True:
            print("\n" + "="*50)
            print("  RIOT API DATA COLLECTOR")
            print("="*50)
            print("\n  1. Add new player")
            print("  2. Refresh a specific player")
            print("  3. Refresh ALL players")
            print("  4. Remove a player")
            print("  5. List all tracked players")
            print("  6. Exit")
            
            choice = input("\nEnter choice (1-6): ").strip()
            
            if choice == '1':
                # Add new player
                print("\n--- ADD NEW PLAYER ---")
                name = input("Summoner Name: ").strip()
                tag = input("Tagline: ").strip()
                region = get_region_choice()
                
                print(f"\nAdding: {name}#{tag} ({region.upper()})")
                print("-"*40)
                update_summoner_data(name, tag, region)
            
            elif choice == '2':
                # Refresh specific player
                players = get_all_tracked_players()
                
                if not players:
                    print("\nNo players tracked yet! Add one first.")
                    continue
                
                print("\n--- REFRESH PLAYER ---")
                print()
                print_player_list(players, numbered=True)
                
                player_choice = input(f"\nSelect player (1-{len(players)}): ").strip()
                
                try:
                    idx = int(player_choice) - 1
                    if 0 <= idx < len(players):
                        pname, ptag, pregion, plevel, pupdated, pgames = players[idx]
                        print(f"\nRefreshing: {pname}#{ptag}")
                        print("-"*40)
                        update_summoner_data(pname, ptag, pregion)
                    else:
                        print("Invalid selection")
                except ValueError:
                    print("Invalid input")
            
            elif choice == '3':
                # Refresh all players
                players = get_all_tracked_players()
                
                if not players:
                    print("\nNo players tracked yet! Add one first.")
                    continue
                
                print(f"\n--- REFRESHING ALL {len(players)} PLAYERS ---")
                
                for pname, ptag, pregion, plevel, pupdated, pgames in players:
                    print(f"\n{'='*40}")
                    print(f"Refreshing: {pname}#{ptag}")
                    print("-"*40)
                    update_summoner_data(pname, ptag, pregion)
                
                print(f"\nAll {len(players)} players updated!")
            
            elif choice == '4':
                # Remove player
                players = get_all_tracked_players()
                
                if not players:
                    print("\nNo players tracked yet!")
                    continue
                
                print("\n--- REMOVE PLAYER ---")
                print()
                print_player_list(players, numbered=True)
                
                player_choice = input(f"\nSelect player to remove (1-{len(players)}): ").strip()
                
                try:
                    idx = int(player_choice) - 1
                    if 0 <= idx < len(players):
                        pname, ptag, pregion, plevel, pupdated, pgames = players[idx]
                        confirm = input(f"\nAre you sure you want to remove {pname}#{ptag}? (y/n): ").strip().lower()
                        if confirm == 'y':
                            remove_player(pname, ptag)
                        else:
                            print("Cancelled")
                    else:
                        print("Invalid selection")
                except ValueError:
                    print("Invalid input")
            
            elif choice == '5':
                # List players
                players = get_all_tracked_players()
                
                if not players:
                    print("\nNo players tracked yet! Add one first.")
                    continue
                
                print("\n--- TRACKED PLAYERS ---\n")
                print_player_list(players, numbered=False, detailed=True)
            
            elif choice == '6':
                print("\nGoodbye!")
                break
            
            else:
                print("\nInvalid choice. Enter 1-6.")
    
    except KeyboardInterrupt:
        print("\n\nCancelled by user")
    except Exception as e:
        print("\n" + "="*50)
        print("ERROR OCCURRED:")
        print("="*50)
        print(f"{type(e).__name__}: {e}")
        import traceback
        traceback.print_exc()
    finally:
        input("\n\nPress Enter to close...")