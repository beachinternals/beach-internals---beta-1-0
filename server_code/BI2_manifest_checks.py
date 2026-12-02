# bi2_manifest_checks.py  (Anvil server module)
#
# The match manifest for beach-cv, built and checked in Anvil.
# The rules are COPIED from beach-cv tools/manifest.py (commit b3dd767): set_problem(),
# scores_problems() and validate(). Only the video-file checks are left out, because Anvil
# never sees the video. beach-cv runs those on the Mac with:  manifest.py check <name>
#
# If the manifest rules change in beach-cv, copy the change here too.
#
# Two functions are used by the rest of the app:
#   build_manifest(...)    -> the manifest as a dict, in exactly the shape beach-cv reads
#   check_manifest(m)      -> (errors, warnings): two lists of plain-English strings

import re
from datetime import date as Date

SLOTS = ("A1", "A2", "B1", "B2")
NET_M = {"W": 2.24, "M": 2.43}       # net height in metres, by gender
SET_TO = (21, 21, 15)                # sets 1 and 2 go to 21, set 3 to 15


def set_problem(i, a, b):
  """What's wrong with set number i's score a-b (i starts at 0), or None if it's fine."""
  to, win, lose = SET_TO[min(i, 2)], max(a, b), min(a, b)
  if a < 0 or b < 0:
    return "scores can't be negative"
  if win < to:
    return f"nobody reached {to} (set {i + 1} is played to {to})"
  if win - lose < 2:
    return "a set is won by 2 points"
  if win > to and win - lose != 2:
    return f"past {to} a set ends as soon as one side leads by 2 (e.g. {win}-{win - 2})"
  return None


def scores_problems(sets):
  """(errors, warnings) for final_set_scores, team A first. None means the score isn't known (a warning)."""
  errors, warnings = [], []
  if sets is None:
    return [], ["final set scores not recorded"]
  if not isinstance(sets, list) or not sets:
    return ["no set scores (use null if the score isn't known)"], []
  won = {"A": 0, "B": 0}
  for i, s in enumerate(sets):
    if not (isinstance(s, list) and len(s) == 2 and all(isinstance(x, int) for x in s)):
      errors.append(f"set {i + 1}: not two whole numbers")
      continue
    if max(won.values()) == 2:
      errors.append(f"set {i + 1}: the match was already over (a team had won two sets)")
    p = set_problem(i, *s)
    if p:
      errors.append(f"set {i + 1} {s[0]}-{s[1]}: {p}")
    won["A" if s[0] > s[1] else "B"] += 1
  if len(sets) > 3:
    errors.append("more than three sets")
  elif not errors and max(won.values()) < 2:
    warnings.append(f"not a complete best of three (sets won A {won['A']}, B {won['B']})")
  return errors, warnings


def parse_scores(text):
  """Turn what the user typed into final_set_scores.
     '21-17, 18-21, 15-12' -> [[21, 17], [18, 21], [15, 12]]   (team A first)
     '' or 'unknown' or '?' -> None   (score not known: allowed, with a warning)
     Raises ValueError with a plain message if it can't be read."""
  text = (text or "").strip()
  if text.lower() in ("", "unknown", "?"):
    return None
  sets = []
  for part in re.split(r"[,;]\s*", text):
    m = re.fullmatch(r"(\d+)\s*[-:]\s*(\d+)", part.strip())
    if not m:
      raise ValueError(f"'{part}': write each set as A-B, e.g. 21-17, 18-21, 15-12")
    sets.append([int(m.group(1)), int(m.group(2))])
  return sets


def make_short_name(date_iso, team_a, team_b):
  """A suggested manifest name (beach-cv's file name and later the JSON's source_match_id),
     e.g. '2026-10-17_Scotlyn-Leila_v_Kate-Elena'. Letters, digits, '.', '_' and '-' only."""
  raw = f"{date_iso}_{team_a}_v_{team_b}"
  raw = raw.replace("/", "-").replace(" ", "-")
  return re.sub(r"[^A-Za-z0-9._-]+", "", raw)


def build_manifest(name, league, gender, year, comp_l1, comp_l2, comp_l3, date_iso, start_time,
                   venue, team_a_name, team_b_name, players, final_set_scores, video_continuity,
                   video_filename):
  """The manifest dict, field for field as beach-cv's manifest.py writes it.
     players = {"A1": {"player_id": "PLYR-...", "name": "...", "jersey": 14}, "A2": {...}, "B1": {...}, "B2": {...}}
     The video's fps / size / length are left null: beach-cv reads them from the video file."""
  return {
    "match_id": name,     # the short name. beach-cv makes the permanent UUID and keeps this as source_match_id
    "league_gender_year": f"{league}|{gender}|{year}",
    "comp_l1": comp_l1, "comp_l2": comp_l2, "comp_l3": comp_l3,
    "date": date_iso, "start_time": start_time,
    "venue": venue, "court_number": None,
    "teams": {"A": team_a_name, "B": team_b_name},
    "players": {slot: {"player_id": p["player_id"], "name": p["name"], "jersey": p["jersey"],
                       "kit_colour": None}
                for slot, p in players.items()},
    "final_set_scores": final_set_scores,
    "video_continuity": video_continuity,
    "net_height_m": NET_M.get(gender),
    "video": {"fps": None, "width": None, "height": None, "duration_s": None,
              "filename": video_filename, "camera": None},
    "cuts_s": None, "calibrations": None, "precision": None, "quality": None,
    "notes": ["made in Anvil (BI 2.0 admin)"],
  }


def check_manifest(m):
  """(errors, warnings) for a manifest. Same rules as beach-cv's manifest.py validate(),
     without opening the video file. Errors block saving; warnings are shown but allowed."""
  errors, warnings = [], []
  if not re.fullmatch(r"[A-Za-z0-9._-]+", str(m.get("match_id") or "")):
    errors.append("name: letters, digits, '.', '_' and '-' only")
  lgy = m.get("league_gender_year") or ""
  parts = lgy.split("|")
  if len(parts) != 3 or not parts[0] or parts[1] not in NET_M or not re.fullmatch(r"\d{4}", parts[2]):
    errors.append(f"league_gender_year {lgy!r}: expected LEAGUE|W or M|YEAR, e.g. NCAA|W|2027")
  elif m.get("net_height_m") != NET_M[parts[1]]:
    errors.append(f"net_height_m {m.get('net_height_m')}: gender {parts[1]} plays at {NET_M[parts[1]]} m")
  try:
    Date.fromisoformat(m.get("date") or "")
  except ValueError:
    errors.append(f"date {m.get('date')!r}: expected YYYY-MM-DD")
  if m.get("start_time") is not None and not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", m["start_time"]):
    errors.append(f"start_time {m['start_time']!r}: expected HH:MM (24 h) or empty")
  players = m.get("players") or {}
  if sorted(players) != list(SLOTS):
    errors.append(f"players: the slots must be exactly {', '.join(SLOTS)}")
  ids = []
  for team in "AB":
    jerseys = []
    for slot in (f"{team}1", f"{team}2"):
      p = players.get(slot) or {}
      j = p.get("jersey")
      if not isinstance(j, int) or not 0 <= j <= 99:
        errors.append(f"{slot}: jersey number {j!r} (0-99 needed)")
      else:
        jerseys.append(j)
      if not p.get("player_id"):
        errors.append(f"{slot}: no player chosen")
      else:
        ids.append(p["player_id"])
    if len(jerseys) == 2 and jerseys[0] == jerseys[1]:
      errors.append(f"team {team}: both players wear {jerseys[0]} (jersey numbers are unique per team)")
  if len(ids) != len(set(ids)):
    errors.append("the same player is chosen in two slots")
  e, w = scores_problems(m.get("final_set_scores"))
  errors += [f"final set scores: {x}" for x in e]
  warnings += [f"final set scores: {x}" for x in w]
  if m.get("video_continuity") not in ("raw", "edited"):
    errors.append("video: choose raw or edited")
  if not (m.get("video") or {}).get("filename"):
    errors.append("video filename: missing")
  return errors, warnings