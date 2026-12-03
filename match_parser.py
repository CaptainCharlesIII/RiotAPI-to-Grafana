# match_parser.py
"""
Turns raw Riot API responses (match details + match timeline) into one flat row
for the `matches` table. No database or API calls happen in here.

PARSER_VERSION is stored on every row (matches.data_version). When you add new
fields in the future, bump PARSER_VERSION and the next "Refresh" in
riot_to_db_postgres.py will automatically re-fetch and fill in older matches.
"""
from datetime import datetime, timezone

# v1 = rows from the old script (data_version is NULL)
# v2 = runes guaranteed + vision + 15-minute laning stats
PARSER_VERSION = 2

LANING_MINUTE = 15            # The "@15" snapshot. Column names say _15, so keep this at 15.
ARENA_QUEUES = {1700, 1710}   # 2v2v2v2 - no lanes, so no laning stats

# Ward types that count as real vision (excludes Teemo shrooms, Nidalee traps, etc.)
VISION_WARD_TYPES = {'YELLOW_TRINKET', 'CONTROL_WARD', 'SIGHT_WARD', 'BLUE_TRINKET'}


def find_participant(info, puuid):
    for participant in info['participants']:
        if participant['puuid'] == puuid:
            return participant
    return None


def find_lane_opponent(info, me):
    """
    Find the enemy who played the same position.
    teamPosition is Riot's "one per team" assigned position (most reliable);
    individualPosition is used as a fallback.
    """
    for key in ('teamPosition', 'individualPosition'):
        position = me.get(key, '')
        if not position or position in ('Invalid', 'NONE'):
            continue
        for participant in info['participants']:
            if participant['teamId'] != me['teamId'] and participant.get(key) == position:
                return participant
    return None


def needs_timeline(info):
    """Only fetch a timeline if the game actually reached the 15-minute mark."""
    return (info.get('gameDuration', 0) >= LANING_MINUTE * 60
            and info.get('queueId') not in ARENA_QUEUES)


def parse_runes(participant):
    perks = participant.get('perks', {}) or {}
    styles = perks.get('styles', []) or []
    primary_style = styles[0] if len(styles) > 0 else {}
    secondary_style = styles[1] if len(styles) > 1 else {}
    primary = primary_style.get('selections', []) or []
    secondary = secondary_style.get('selections', []) or []
    stat_perks = perks.get('statPerks', {}) or {}

    def pick(selections, i):
        return selections[i].get('perk', 0) if len(selections) > i else 0

    return {
        'primary_rune_tree': primary_style.get('style', 0),
        'primary_keystone': pick(primary, 0),
        'primary_rune1': pick(primary, 1),
        'primary_rune2': pick(primary, 2),
        'primary_rune3': pick(primary, 3),
        'secondary_rune_tree': secondary_style.get('style', 0),
        'secondary_rune1': pick(secondary, 0),
        'secondary_rune2': pick(secondary, 1),
        'stat_rune1': stat_perks.get('offense', 0),
        'stat_rune2': stat_perks.get('flex', 0),
        'stat_rune3': stat_perks.get('defense', 0),
    }


def parse_timeline_stats(timeline, my_id, opponent_id=None, minute=LANING_MINUTE):
    """
    Stats at the given minute from the match timeline.
    Returns {} if the timeline is missing or the game ended before that minute.

    Note: Riot's timeline has no running "vision score", so ward placements/kills
    up to 15:00 are stored as the early-vision stat instead.
    """
    if not timeline:
        return {}
    frames = timeline.get('info', {}).get('frames', [])
    if len(frames) <= minute:
        return {}

    frame = frames[minute]
    cutoff = frame['timestamp']
    participant_frames = frame.get('participantFrames', {})

    def snapshot(pid):
        pf = participant_frames.get(str(pid))
        if not pf:
            return None
        damage = pf.get('damageStats', {}) or {}
        return {
            'gold': pf.get('totalGold', 0),
            'cs': pf.get('minionsKilled', 0) + pf.get('jungleMinionsKilled', 0),
            'xp': pf.get('xp', 0),
            'level': pf.get('level', 0),
            'damage': damage.get('totalDamageDoneToChampions', 0),
            'damage_taken': damage.get('totalDamageTaken', 0),
        }

    # Count kills / deaths / assists / wards from events up to the snapshot
    kills = deaths = assists = 0
    wards_placed = wards_killed = control_wards = 0
    for f in frames[:minute + 1]:
        for event in f.get('events', []):
            if event.get('timestamp', 0) > cutoff:
                continue
            etype = event.get('type')
            if etype == 'CHAMPION_KILL':
                if event.get('killerId') == my_id:
                    kills += 1
                if event.get('victimId') == my_id:
                    deaths += 1
                if my_id in (event.get('assistingParticipantIds') or []):
                    assists += 1
            elif etype == 'WARD_PLACED' and event.get('creatorId') == my_id:
                if event.get('wardType') in VISION_WARD_TYPES:
                    wards_placed += 1
                    if event.get('wardType') == 'CONTROL_WARD':
                        control_wards += 1
            elif etype == 'WARD_KILL' and event.get('killerId') == my_id:
                wards_killed += 1

    me = snapshot(my_id)
    if not me:
        return {}

    stats = {
        'gold_15': me['gold'],
        'cs_15': me['cs'],
        'xp_15': me['xp'],
        'level_15': me['level'],
        'damage_15': me['damage'],
        'damage_taken_15': me['damage_taken'],
        'kills_15': kills,
        'deaths_15': deaths,
        'assists_15': assists,
        'kda_15': round((kills + assists) / max(deaths, 1), 2),
        'wards_placed_15': wards_placed,
        'wards_killed_15': wards_killed,
        'control_wards_15': control_wards,
    }

    opp = snapshot(opponent_id) if opponent_id else None
    if opp:
        stats.update({
            'opp_gold_15': opp['gold'],
            'opp_cs_15': opp['cs'],
            'opp_xp_15': opp['xp'],
            'opp_level_15': opp['level'],
            'opp_damage_15': opp['damage'],
            'gold_diff_15': me['gold'] - opp['gold'],
            'cs_diff_15': me['cs'] - opp['cs'],
            'xp_diff_15': me['xp'] - opp['xp'],
            'damage_diff_15': me['damage'] - opp['damage'],
        })
    return stats


def build_match_row(match_id, data, puuid, display_name, timeline=None):
    """
    Build one `matches` row for this player.
    Returns None if the player isn't in the match.
    """
    info = data['info']
    me = find_participant(info, puuid)
    if not me:
        return None

    my_team_id = me['teamId']
    # Same `lane` value the original script stored
    my_lane = me.get('individualPosition', '') or me.get('teamPosition', '') or me.get('lane', '')

    opponent = find_lane_opponent(info, me)
    enemy_champion = opponent['championName'] if opponent else 'Unknown'

    allies, enemies = [], []
    for participant in info['participants']:
        if participant['puuid'] == puuid:
            continue
        if participant['teamId'] == my_team_id:
            allies.append(participant['championName'])
        else:
            enemies.append(participant['championName'])
    allies = (allies + [''] * 4)[:4]
    enemies = (enemies + [''] * 5)[:5]

    challenges = me.get('challenges', {}) or {}

    row = {
        'match_id': match_id,
        'puuid': puuid,
        'summoner_name': display_name,
        'game_date': datetime.fromtimestamp(info['gameEndTimestamp'] / 1000, tz=timezone.utc).replace(tzinfo=None),
        'champion': me['championName'],
        'kills': me['kills'],
        'deaths': me['deaths'],
        'assists': me['assists'],
        'kda': round((me['kills'] + me['assists']) / max(me['deaths'], 1), 2),
        'win': me['win'],
        'game_mode': info['gameMode'],
        'queue_id': info.get('queueId', 0),
        'total_damage': me['totalDamageDealtToChampions'],
        'gold_earned': me['goldEarned'],
        'cs': me['totalMinionsKilled'] + me['neutralMinionsKilled'],
        'game_duration': info['gameDuration'] // 60,
        'game_duration_seconds': info['gameDuration'],
        'lane': my_lane,
        'team_position': me.get('teamPosition', ''),
        'role': me.get('role', ''),
        'enemy_champion': enemy_champion,
        # Team compositions
        'ally1': allies[0], 'ally2': allies[1], 'ally3': allies[2], 'ally4': allies[3],
        'enemy1': enemies[0], 'enemy2': enemies[1], 'enemy3': enemies[2],
        'enemy4': enemies[3], 'enemy5': enemies[4],
        # Items
        **{f'item{i}': me.get(f'item{i}', 0) for i in range(7)},
        # Summoner spells
        'summoner1_id': me.get('summoner1Id', 0),
        'summoner2_id': me.get('summoner2Id', 0),
        # End-of-game vision
        'vision_score': me.get('visionScore', 0),
        'wards_placed': me.get('wardsPlaced', 0),
        'wards_killed': me.get('wardsKilled', 0),
        'control_wards_placed': me.get('detectorWardsPlaced', 0),
        # Laning extras that Riot already computes in match details
        'turret_plates_taken': challenges.get('turretPlatesTaken'),
        'solo_kills': challenges.get('soloKills'),
        # Runes
        **parse_runes(me),
    }

    # 15-minute laning stats
    if timeline:
        row.update(parse_timeline_stats(
            timeline,
            my_id=me['participantId'],
            opponent_id=opponent['participantId'] if opponent else None,
        ))

    # Mark the row complete only if we got everything we expected.
    # Incomplete rows stay NULL and get retried on the next refresh.
    complete = (timeline is not None) or not needs_timeline(info)
    row['data_version'] = PARSER_VERSION if complete else None
    return row
