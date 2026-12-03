# riot_api_wrapper.py
from riotwatcher import LolWatcher, RiotWatcher, ApiError
import pandas as pd
import requests
import os
import time
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Get API key from .env file
api_key = os.getenv('RIOT_API_KEY')

if not api_key:
    raise ValueError("RIOT_API_KEY not found in .env file!")

watcher = LolWatcher(api_key)
riot_watcher = RiotWatcher(api_key)

DDRAGON_URL = "https://ddragon.leagueoflegends.com"


# ==========================================
# Routing helpers
# ==========================================
def get_account_routing(region):
    """Routing value for account-v1 (only americas / europe / asia exist)."""
    if region in ['na1', 'br1', 'la1', 'la2', 'oc1']:
        return 'americas'
    elif region in ['euw1', 'eun1', 'tr1', 'ru']:
        return 'europe'
    elif region in ['kr', 'jp1']:
        return 'asia'
    elif region in ['ph2', 'sg2', 'th2', 'tw2', 'vn2']:
        return 'asia'
    return 'americas'


def get_match_routing(region):
    """Routing value for match-v5 (OCE + SEA servers go through 'sea')."""
    if region in ['na1', 'br1', 'la1', 'la2']:
        return 'americas'
    elif region in ['euw1', 'eun1', 'tr1', 'ru']:
        return 'europe'
    elif region in ['kr', 'jp1']:
        return 'asia'
    elif region in ['oc1', 'ph2', 'sg2', 'th2', 'tw2', 'vn2']:
        return 'sea'
    return 'americas'


def _rate_limit_wait(response=None, default=120):
    """Sleep for Riot's Retry-After header if present, otherwise `default` seconds."""
    wait = default
    try:
        if response is not None and response.headers.get('Retry-After'):
            wait = int(response.headers['Retry-After']) + 1
    except (ValueError, AttributeError):
        pass
    print(f"\nRate limit hit, waiting {wait}s...")
    time.sleep(wait)


# ==========================================
# Riot API calls
# ==========================================
def get_summoner(name, tag, region='na1'):
    """Get summoner info by Riot ID (name#tag)"""
    try:
        routing = get_account_routing(region)

        # Get account info (returns puuid)
        account = riot_watcher.account.by_riot_id(routing, name, tag)

        # Get summoner info using puuid
        summoner = watcher.summoner.by_puuid(region, account['puuid'])

        # Add the puuid to summoner dict (we need it for ranked)
        summoner['puuid'] = account['puuid']

        return summoner
    except ApiError as err:
        if err.response.status_code == 429:
            _rate_limit_wait(err.response)
            return get_summoner(name, tag, region)
        elif err.response.status_code == 404:
            print(f"Summoner {name}#{tag} not found.")
            return None
        else:
            raise


def get_match_history(puuid, region='americas', count=20, start_time=None):
    try:
        if count <= 100:
            if start_time:
                return watcher.match.matchlist_by_puuid(region, puuid, count=count, start_time=int(start_time))
            else:
                return watcher.match.matchlist_by_puuid(region, puuid, count=count)
        else:
            # Fetch in batches of 100
            all_matches = []
            start = 0
            remaining = count

            while remaining > 0:
                batch_size = min(remaining, 100)
                if start_time:
                    matches = watcher.match.matchlist_by_puuid(region, puuid, start=start, count=batch_size, start_time=int(start_time))
                else:
                    matches = watcher.match.matchlist_by_puuid(region, puuid, start=start, count=batch_size)

                if not matches:
                    break

                all_matches.extend(matches)
                start += batch_size
                remaining -= batch_size
                time.sleep(0.5)

            return all_matches
    except ApiError as err:
        if err.response.status_code == 429:
            _rate_limit_wait(err.response)
            return get_match_history(puuid, region, count, start_time)
        else:
            raise


def get_match_details(match_id, region='americas'):
    try:
        return watcher.match.by_id(region, match_id)
    except ApiError as err:
        if err.response.status_code == 429:
            _rate_limit_wait(err.response)
            return get_match_details(match_id, region)
        elif err.response.status_code == 404:
            return None
        else:
            raise


def get_match_timeline(match_id, region='americas'):
    """
    Minute-by-minute timeline for a match (match-v5 /timeline endpoint).
    Contains a snapshot ("frame") of every player's gold/xp/cs/damage each minute,
    plus events (kills, wards, objectives) with timestamps.
    """
    try:
        return watcher.match.timeline_by_match(region, match_id)
    except ApiError as err:
        if err.response.status_code == 429:
            _rate_limit_wait(err.response)
            return get_match_timeline(match_id, region)
        elif err.response.status_code == 404:
            return None
        else:
            raise


def get_ranked_stats(puuid, region='na1'):
    """Get ranked stats using PUUID"""
    try:
        # Go directly to the league endpoint - no account lookup needed
        url = f"https://{region}.api.riotgames.com/lol/league/v4/entries/by-puuid/{puuid}"
        headers = {"X-Riot-Token": api_key}

        response = requests.get(url, headers=headers)

        if response.status_code == 200:
            return response.json()
        elif response.status_code == 429:
            _rate_limit_wait(response)
            return get_ranked_stats(puuid, region)
        else:
            print(f"League API status: {response.status_code}")
            return []

    except Exception as e:
        print(f"Ranked stats error: {e}")
        return []


# ==========================================
# Data Dragon (static data - no API key / rate limit needed)
# ==========================================

# Stat shards are not in runesReforged.json, so they are listed here.
# (5002 Armor / 5003 Magic Resist were removed in 2024 but kept for older games.)
STAT_SHARDS = {
    5008: ('Adaptive Force', 'StatModsAdaptiveForceIcon.png'),
    5005: ('Attack Speed', 'StatModsAttackSpeedIcon.png'),
    5007: ('Ability Haste', 'StatModsCDRScalingIcon.png'),
    5010: ('Move Speed', 'StatModsMovementSpeedIcon.png'),
    5001: ('Health Scaling', 'StatModsHealthScalingIcon.png'),
    5011: ('Health', 'StatModsHealthPlusIcon.png'),
    5013: ('Tenacity and Slow Resist', 'StatModsTenacityIcon.png'),
    5002: ('Armor', 'StatModsArmorIcon.png'),
    5003: ('Magic Resist', 'StatModsMagicResIcon.MagicResist_Fix.png'),
}


def get_ddragon_versions():
    """All Data Dragon patch versions, newest first."""
    response = requests.get(f"{DDRAGON_URL}/api/versions.json", timeout=15)
    response.raise_for_status()
    return response.json()


def get_rune_reference(version):
    """
    Rune names/icons for one patch, flattened to rows that match the `runes` table.
    Includes the 5 rune trees, every rune, and the stat shards.
    """
    url = f"{DDRAGON_URL}/cdn/{version}/data/en_US/runesReforged.json"
    response = requests.get(url, timeout=15)
    response.raise_for_status()

    rows = []
    for tree in response.json():
        rows.append({
            'rune_id': tree['id'],
            'rune_name': tree['name'],
            'rune_key': tree['key'],
            'rune_image': f"{DDRAGON_URL}/cdn/img/{tree['icon']}",
            'rune_tree': tree['name'],
            'rune_tree_id': tree['id'],
            'rune_type': 'tree',
            'rune_slot': None,
            'short_desc': None,
        })
        for slot_index, slot in enumerate(tree['slots']):
            for rune in slot['runes']:
                rows.append({
                    'rune_id': rune['id'],
                    'rune_name': rune['name'],
                    'rune_key': rune['key'],
                    'rune_image': f"{DDRAGON_URL}/cdn/img/{rune['icon']}",
                    'rune_tree': tree['name'],
                    'rune_tree_id': tree['id'],
                    'rune_type': 'keystone' if slot_index == 0 else 'minor',
                    'rune_slot': slot_index,
                    'short_desc': rune.get('shortDesc'),
                })

    for shard_id, (name, icon) in STAT_SHARDS.items():
        rows.append({
            'rune_id': shard_id,
            'rune_name': name,
            'rune_key': name.replace(' ', ''),
            'rune_image': f"{DDRAGON_URL}/cdn/img/perk-images/StatMods/{icon}",
            'rune_tree': 'Stat Shards',
            'rune_tree_id': None,
            'rune_type': 'shard',
            'rune_slot': None,
            'short_desc': f"+{name}",
        })
    return rows
