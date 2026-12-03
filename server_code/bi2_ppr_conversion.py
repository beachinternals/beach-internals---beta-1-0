# bi2_ppr_conversion.py  (Anvil server module)
#
# BI 2.0: turn a beach-cv export (JSON, format 0.3) into a PPR2 table, one row per point.
# This is the 2.0 version of btd_ppr_conversion. The 1.0 code is not touched.
# The plan and every rule below are written down in BI2_PPR2_MAPPING.md (read it first).
#
# The file has two layers:
#   1. PURE functions (no database): build_ppr2_rows(...) and friends. They only use plain
#      Python dicts and lists, so they are easy to test.
#   2. One server function, bi2_convert_to_ppr2(match_name), that reads the bi2_files row,
#      looks up the player names, calls the pure functions and saves the CSV in the row.
#
# FIRST VERSION: the core only (points, touches, positions, score, winner, outcome).
# Zones, distances, speeds, tactic, pressure and weather come in a later step.
# Missing values are None (never 0 or ""). The export has many nulls; that is normal.

import io
import json
from datetime import datetime, timezone

import anvil
import anvil.server
from anvil.tables import app_tables

import pandas as pd

from bi2_admin_server import require_internals

CONVERTER_VERSION = "0.1"

# ---- rules (see BI2_PPR2_MAPPING.md) -----------------------------------------------------------
WINNING = ("ace", "kill", "point")       # the team that made this touch scores
LOSING = ("error", "blocked")            # the team that made this touch loses the point
TERMINAL = WINNING + LOSING              # a touch with one of these ends the point
SET_TO = (21, 21, 15)                    # sets 1 and 2 go to 21, set 3 to 15 (win by 2)
TOUCHES = ("serve", "pass", "set", "att", "dig")     # the five touches kept in a PPR row
TRACK_FIELDS = ("x", "y", "x_err", "y_err", "vx", "vy", "v_conf", "id", "in_air", "detected")
CONF_PARTS = ("all", "touch", "type", "name")
PPR_SLOTS = ("a1", "a2", "b1", "b2")     # the players in PPR order (alphabetical by name in each pair)
NET_Y = 8.0                              # the net is at y = 8 in the export (0 to 16 along the court)


def _other(team):
  """The other team: "A" -> "B"."""
  return "B" if team == "A" else "A"


# ==================================================================================================
# Column layout (the same names as the 1.0 PPR, plus the new 2.0 columns)
# ==================================================================================================
def ppr2_columns():
  """All PPR2 column names, in order."""
  cols = ["league", "gender", "year", "comp_l1", "comp_l2", "comp_l3", "team", "game_date", "filename",
          "video_id", "rally_id", "venue_id", "weather_id", "match_time",
          "temperature_f", "wind_speed_mph", "wind_gust_mph", "humidity_percent",
          "point_no", "set", "a_set_diff", "a_score_diff", "a_score", "teama", "player_a1", "player_a2",
          "b_score", "teamb", "player_b1", "player_b2"]
  # Per touch: the player, whether it happened, and where/when it started and ended
  for t in TOUCHES:
    cols.append(f"{t}_player")
    if t != "serve":
      cols.append(f"{t}_yn")
    for end in ("src", "dest"):
      cols += [f"{t}_{end}_x", f"{t}_{end}_y", f"{t}_{end}_t",
               f"{t}_{end}_zone_depth", f"{t}_{end}_zone_net"]     # zones are filled in a later step
    cols += [f"{t}_dist", f"{t}_dur", f"{t}_speed", f"{t}_angle", f"{t}_action_id", f"{t}_height"]
  cols += ["pass_touch_position", "pass_touch_type", "set_touch_type", "att_touch_height",
           "att_angular_zone", "dig_quality", "dig_type",
           "point_outcome", "point_outcome_team", "last_action_id", "near_court"]
  # New in 2.0
  cols += ["point_winner", "outcome_conflict", "match_id", "source_match_id", "video_filename",
           "ppr2_version"]
  for slot in PPR_SLOTS:
    cols += [f"player_{slot}_id", f"jersey_{slot}"]
  for t in TOUCHES:
    cols += [f"{t}_src_from", f"{t}_ball_z", f"{t}_player_conf"]
    cols += [f"{t}_conf_{part}" for part in CONF_PARTS]
    for slot in PPR_SLOTS:
      cols += [f"{t}_{slot}_{field}" for field in TRACK_FIELDS]
  return cols


# ==================================================================================================
# Coordinates
# ==================================================================================================
def _source_of(action):
  """Where a touch happened: (x, y, z, where_from). The ball position if the export has one, else
  the touching player's own position, else all None."""
  ball = action.get("ball")
  if ball and ball.get("x") is not None and ball.get("y") is not None:
    return ball["x"], ball["y"], ball.get("z"), "ball"
  slot = action.get("player")
  tracked = (action.get("players") or {}).get(slot) if slot else None
  if tracked and tracked.get("x") is not None and tracked.get("y") is not None:
    return tracked["x"], tracked["y"], None, "player"
  return None, None, None, None


def _flip(rotate, x, y):
  """Export position (x across 0..8, y along 0..16) -> PPR position (x 0..8, y -8..+8, net at 0).
  Normal: the serving team is at the low-y end, so it ends up at y = -8 (the near court).
  Rotate: the serving team is at the high-y end, so turn the court 180 degrees (x -> 8 - x, y -> 8 - y)
  and the serving team is again at y = -8. None stays None."""
  new_x = None if x is None else (8 - x if rotate else x)
  new_y = None if y is None else (NET_Y - y if rotate else y - NET_Y)
  return new_x, new_y


def _flip_velocity(rotate, vx, vy):
  """Velocities turn with the court: the 180 degree rotation reverses both directions."""
  if not rotate:
    return vx, vy
  return (None if vx is None else -vx), (None if vy is None else -vy)


def decide_rotation(serve, receive):
  """True if this point's serving team stands at the HIGH-y end of the export's court (so the
  court must be rotated). The serve's own position decides; if it is missing, the receive
  (which is at the other end) decides; if both are missing, no rotation."""
  _, y, _, _ = _source_of(serve)
  if y is None:
    slot_y = ((serve.get("players") or {}).get(serve.get("player")) or {}).get("y")
    y = slot_y
  if y is not None:
    return y > NET_Y
  if receive is not None:
    _, ry, _, _ = _source_of(receive)
    if ry is not None:
      return ry < NET_Y
  return False


# ==================================================================================================
# One point (one rally)
# ==================================================================================================
def _terminal_index(touches):
  """Index of the first touch with a terminal outcome (ace, kill, point, error, blocked), or None."""
  for i, a in enumerate(touches):
    if a.get("outcome") in TERMINAL:
      return i
  return None


def _point_code(action, in_trans):
  """(point_outcome, team that made the terminal touch). See section 5 of the mapping."""
  kind, team, outcome = action["type"], action["team"], action["outcome"]
  if kind == "serve":
    return ("TSA" if outcome == "ace" else "TSE"), team
  if in_trans:
    return ("TK" if outcome in WINNING else "TE"), team
  if kind == "receive":
    return "TSE", team          # a receive error: the serving team scores
  return ("FBK" if outcome in WINNING else "FBE"), team


def _landing_winner(landing, server_team, server_low, last_team):
  """Who won, judged from where the ball landed. Only used for the last rally of a match, which has
  no next serve. server_low = True if the serving team stands at the low-y end."""
  if landing is None:
    return None
  if landing.get("outcome") == "in":
    ball = landing.get("ball") or {}
    if ball.get("y") is not None and server_low is not None:
      landed_low = ball["y"] < NET_Y
      side_team = server_team if landed_low == server_low else _other(server_team)
      return _other(side_team)         # the team whose court the ball hit loses
  if landing.get("outcome") in ("out", "net") and last_team in ("A", "B"):
    return _other(last_team)           # the team that touched last lost it
  return None


def build_point(actions, labels, slot_of):
  """Build one PPR2 row from the actions of one rally.
  labels:  {"A": "<pair label A>", "B": "<pair label B>"}
  slot_of: {"A1": "a1", "A2": "a2", "B1": "b1", "B2": "b2"}  (export slot -> PPR slot)
  Returns (row, meta), or (None, None) if the rally has no serve. meta carries what the score step needs."""
  actions = sorted(actions, key=lambda a: a["action"])
  touches = [a for a in actions if a["type"] != "landing"]
  landing = next((a for a in actions if a["type"] == "landing"), None)
  if not touches or touches[0]["type"] != "serve":
    return None, None
  serve = touches[0]
  serve_team = serve["team"]
  receive = next((a for a in touches if a["type"] == "receive"), None)
  rotate = decide_rotation(serve, receive)

  # --- where does the point end? Everything after the first terminal touch is dropped ---
  terminal_i = _terminal_index(touches)
  kept = touches if terminal_i is None else touches[:terminal_i + 1]
  # the sequence used for "destination = the next touch's source". The landing comes last, but only if
  # no touches were dropped (otherwise we don't know where the ball really went).
  sequence = kept + ([landing] if landing is not None and len(kept) == len(touches) else [])

  # --- walk through the touches (the same transition rules as 1.0) ---
  recorded = {}                  # touch name -> the action that was recorded for it
  in_trans = False
  count = 1                      # touches counted since the serve (the serve is 1)
  recorded["serve"] = serve
  terminal_in_trans = False
  for a in kept[1:]:
    kind = a["type"]
    # a touch by the serving team after the serve, or the 5th touch, starts transition
    if kind not in ("serve", "receive") and (a["team"] == serve_team or count >= 5):
      in_trans = True
    if a is kept[-1] and terminal_i is not None:
      terminal_in_trans = in_trans
    if kind == "receive" and not in_trans and "pass" not in recorded:
      recorded["pass"] = a
      count += 1
    elif kind == "set" and not in_trans:
      recorded["set"] = a
      count += 1
    elif kind == "attack" and not in_trans:
      recorded["att"] = a
      count += 1
    elif kind == "dig":
      if not in_trans:
        if "set" not in recorded:          # a dig before transition is the first-ball set
          recorded["set"] = a
          count += 1
      elif "dig" not in recorded:          # only the first dig of transition is kept
        recorded["dig"] = a
        count += 1
    # block, free_ball and free_ball_received are not recorded as touches

  # --- the row ---
  row = {col: None for col in ppr2_columns()}
  for t in ("pass", "set", "att", "dig"):
    row[f"{t}_yn"] = "Y" if t in recorded else "N"
  row["near_court"] = not rotate

  def pair(team):
    return labels.get(team)

  for t, a in recorded.items():
    x, y, z, src_from = _source_of(a)
    x, y = _flip(rotate, x, y)
    row[f"{t}_src_x"], row[f"{t}_src_y"], row[f"{t}_src_t"] = x, y, a.get("time_s")
    row[f"{t}_action_id"] = a.get("action_id")
    row[f"{t}_src_from"], row[f"{t}_ball_z"] = src_from, z
    row[f"{t}_player_conf"] = a.get("player_conf")
    for part in CONF_PARTS:
      row[f"{t}_conf_{part}"] = (a.get("conf") or {}).get(part)
    # the player's name comes from the slot (filled in later by the caller, from labels)
    row[f"{t}_player"] = a.get("player")        # the export slot for now: A1 / B2 ...
    # destination = the next action's source
    nxt = sequence[sequence.index(a) + 1] if a in sequence and sequence.index(a) + 1 < len(sequence) else None
    if nxt is not None:
      dx, dy, _, _ = _source_of(nxt)
      dx, dy = _flip(rotate, dx, dy)
      row[f"{t}_dest_x"], row[f"{t}_dest_y"], row[f"{t}_dest_t"] = dx, dy, nxt.get("time_s")
    # all four players' tracking data at this touch, in PPR order
    for export_slot, ppr_slot in slot_of.items():
      tracked = (a.get("players") or {}).get(export_slot) or {}
      px, py = _flip(rotate, tracked.get("x"), tracked.get("y"))
      pvx, pvy = _flip_velocity(rotate, tracked.get("vx"), tracked.get("vy"))
      values = {"x": px, "y": py, "x_err": tracked.get("x_err"), "y_err": tracked.get("y_err"),
                "vx": pvx, "vy": pvy, "v_conf": tracked.get("v_conf"), "id": tracked.get("id"),
                "in_air": tracked.get("in_air"), "detected": tracked.get("detected")}
      for field, value in values.items():
        row[f"{t}_{ppr_slot}_{field}"] = value

  # details the export sometimes has (all may be missing)
  if "pass" in recorded:
    detail = recorded["pass"].get("detail") or {}
    row["pass_height"] = (detail.get("pass_height") or {}).get("value")
    row["pass_touch_position"] = (detail.get("pass_touch_posn") or {}).get("value")
  if "set" in recorded:
    row["set_touch_type"] = ((recorded["set"].get("detail") or {}).get("set_type") or {}).get("value")

  # --- outcome of the terminal touch ---
  terminal_winner = None
  if terminal_i is not None:
    t_action = touches[terminal_i]
    code, code_team = _point_code(t_action, terminal_in_trans)
    row["point_outcome"] = code
    row["point_outcome_team"] = pair(code_team)
    row["last_action_id"] = t_action.get("action_id")
    terminal_winner = t_action["team"] if t_action["outcome"] in WINNING else _other(t_action["team"])

  # the server's position decides which end is "low" (used by the landing fallback)
  _, sy, _, _ = _source_of(serve)
  if sy is None:
    sy = ((serve.get("players") or {}).get(serve.get("player")) or {}).get("y")
  server_low = None if sy is None else sy < NET_Y
  last_team = kept[-1]["team"]
  meta = {
    "rally": serve["rally"], "server_team": serve_team, "terminal_winner": terminal_winner,
    "landing_winner": _landing_winner(landing, serve_team, server_low, last_team),
    "terminal_action_id": row["last_action_id"],
  }
  return row, meta


# ==================================================================================================
# Winner, score and sets
# ==================================================================================================
def decide_winners(metas):
  """For each rally: (winner, conflict, how). The winner is the team that serves the NEXT rally.
  The last rally has no next serve, so: the terminal touch, then the landing, then None.
  conflict = True if the terminal touch points to a different winner than the next server."""
  results = []
  for i, meta in enumerate(metas):
    implied = meta["terminal_winner"]
    if i + 1 < len(metas):
      winner = metas[i + 1]["server_team"]
      conflict = implied is not None and implied != winner
      how = "next server"
    else:
      winner = implied or meta["landing_winner"]
      conflict = False
      how = "terminal touch" if implied else ("landing" if winner else "unknown")
    results.append((winner, conflict, how))
  return results


def score_points(winners):
  """Count the points. winners = a list of "A", "B" or None (unknown), one per point, in order.
  Returns one dict per point with the score AFTER the point, like 1.0, plus the finished set scores.
  A set ends at 21 (sets 1 and 2) or 15 (set 3), won by 2."""
  a = b = 0
  set_no = 1
  set_diff = 0                        # sets won by A minus sets won by B, before this point
  rows, finished = [], []
  for winner in winners:
    entry = {"set": set_no, "a_set_diff": set_diff}
    if winner == "A":
      a += 1
    elif winner == "B":
      b += 1
    entry["a_score"], entry["b_score"], entry["a_score_diff"] = a, b, a - b
    rows.append(entry)
    target = SET_TO[min(set_no - 1, len(SET_TO) - 1)]
    if max(a, b) >= target and abs(a - b) >= 2:
      finished.append([a, b])
      set_diff += 1 if a > b else -1
      set_no += 1
      a = b = 0
  if a or b:
    finished.append([a, b])           # a set still in progress at the end of the file
  return rows, finished


# ==================================================================================================
# The whole match
# ==================================================================================================
def pair_labels(names):
  """names = {"A1": "<name>", "A2": ..., "B1": ..., "B2": ...} (the PPR style: TEAM NUMBER SHORTNAME).
  Each pair is sorted alphabetically by name, as 1.0 does. Returns (labels, slot_of, ppr_names):
    labels:    {"A": "<name1> <name2>", "B": ...}   (joined by ONE space)
    slot_of:   export slot -> PPR slot ("A1" -> "a2" if A1's name sorts second)
    ppr_names: PPR slot -> name"""
  labels, slot_of, ppr_names = {}, {}, {}
  for team in ("A", "B"):
    pair = sorted([f"{team}1", f"{team}2"], key=lambda slot: names[slot])
    for position, export_slot in enumerate(pair, start=1):
      ppr_slot = f"{team.lower()}{position}"
      slot_of[export_slot] = ppr_slot
      ppr_names[ppr_slot] = names[export_slot]
    labels[team] = f"{ppr_names[team.lower() + '1']} {ppr_names[team.lower() + '2']}"
  return labels, slot_of, ppr_names


def build_ppr2_rows(data, base, names, ids, jerseys):
  """The PPR2 rows for a whole match.
  data:    the parsed beach-cv export
  base:    values for the identity columns (league, gender, year, comp_l1.., team, game_date, filename,
           venue_id, match_time, video_filename)
  names:   {"A1": "<TEAM NUMBER SHORTNAME>", ...}, ids: {"A1": "PLYR-...", ...}, jerseys: {"A1": "07", ...}
  Returns (rows, issues): rows is a list of dicts, issues a list of plain-English strings."""
  issues = []
  labels, slot_of, ppr_names = pair_labels(names)

  by_rally = {}
  for a in data["actions"]:
    by_rally.setdefault(a["rally"], []).append(a)

  rows, metas = [], []
  for rally in sorted(by_rally):
    row, meta = build_point(by_rally[rally], labels, slot_of)
    if row is None:
      issues.append(f"rally {rally}: no serve, so the rally was skipped")
      continue
    rows.append(row)
    metas.append(meta)

  winners = decide_winners(metas)
  scores, finished = score_points([w for w, _, _ in winners])

  for index, (row, meta, (winner, conflict, how), score) in enumerate(zip(rows, metas, winners, scores)):
    row.update(score)
    row["point_no"] = index                      # starts at 0, as in 1.0
    row["rally_id"] = meta["rally"]
    row["point_winner"] = labels.get(winner)
    row["outcome_conflict"] = conflict
    if conflict:
      issues.append(f"rally {meta['rally']}: the terminal touch (action {meta['terminal_action_id']}) says "
                    f"team {meta['terminal_winner']} won, but team {winner} serves next; "
                    f"the score follows the next server")
    if winner is None:
      issues.append(f"rally {meta['rally']}: nobody could be named the winner, so the score was not changed")
    elif how != "next server":
      issues.append(f"rally {meta['rally']}: last rally, winner taken from the {how}")
    row["teama"], row["teamb"] = labels["A"], labels["B"]
    # the touch columns hold the export slot (A1..); turn them into the PPR names
    for t in TOUCHES:
      slot = row[f"{t}_player"]
      row[f"{t}_player"] = names.get(slot) if slot else None
    for key in ("league", "gender", "year", "comp_l1", "comp_l2", "comp_l3", "team", "game_date", "filename",
                "venue_id", "match_time"):
      row[key] = base.get(key)
    row["video_filename"] = base.get("video_filename")
    row["match_id"] = data["header"].get("match_id")
    row["video_id"] = row["match_id"]            # the unique id of the match (see the mapping, section 8)
    row["source_match_id"] = data["match"].get("source_match_id")
    row["ppr2_version"] = CONVERTER_VERSION
    for slot, name in ppr_names.items():
      row[f"player_{slot}"] = name
    export_of = {ppr: export for export, ppr in slot_of.items()}
    for slot in PPR_SLOTS:
      row[f"player_{slot}_id"] = ids.get(export_of[slot])
      row[f"jersey_{slot}"] = jerseys.get(export_of[slot])

  # a cross-check against the final scores in the export, when it has them
  given = data["match"].get("final_set_scores")
  if given and rows and [list(s) for s in given] != finished:
    issues.append(f"the counted set scores {finished} are not the final_set_scores in the file {given}")
  return rows, issues


# ==================================================================================================
# The server function (reads and saves the bi2_files row)
# ==================================================================================================
def _ppr_name(player_id, league, gender, year):
  """The 1.0 style name 'TEAM NUMBER SHORTNAME' for a player_id, from master_player, or None."""
  found = list(app_tables.master_player.search(player_uuid=player_id))
  if not found:
    return None
  same_year = [r for r in found if (r['league'], r['gender'], r['year']) == (league, gender, year)]
  r = (same_year or found)[0]
  return f"{r['team']} {str(r['number'] or '')} {r['shortname']}".strip()


@anvil.server.callable
def bi2_convert_to_ppr2(match_name: str) -> dict:
  """Convert the stored beach-cv export of one match to a PPR2 table and save it on the bi2_files row.
  Returns {"ok", "errors", "issues", "n_points", "match_name"}.
    errors: the conversion could not run; nothing is saved
    issues: things worth a look (conflicts, unknown winners); the table IS saved"""
  require_internals()

  def refuse(*errors):
    return {"ok": False, "errors": list(errors), "issues": [], "n_points": 0, "match_name": match_name}

  row = app_tables.bi2_files.get(match_name=match_name)
  if row is None:
    return refuse(f"no manifest named '{match_name}'")
  if row['exchange_file'] is None:
    return refuse(f"'{match_name}' has no beach-cv file imported yet")
  data = json.loads(row['exchange_file'].get_bytes().decode("utf-8"))

  # the four players: names from master_player, by player_id (never by the name in any file)
  ids = {"A1": row['player_a1'], "A2": row['player_a2'], "B1": row['player_b1'], "B2": row['player_b2']}
  jerseys = {"A1": row['jersey_a1'], "A2": row['jersey_a2'], "B1": row['jersey_b1'], "B2": row['jersey_b2']}
  names, missing = {}, []
  for slot, player_id in ids.items():
    name = _ppr_name(player_id, row['league'], row['gender'], row['year']) if player_id else None
    if name is None:
      missing.append(f"{slot}: player_id {player_id} was not found in master_player")
    else:
      names[slot] = name
  if missing:
    return refuse(*missing)

  venue = app_tables.venue.get(venue_name=row['venue'], venue_league=row['league']) if row['venue'] else None
  base = {
    "league": row['league'], "gender": row['gender'], "year": row['year'],
    "comp_l1": row['comp_l1'], "comp_l2": row['comp_l2'], "comp_l3": row['comp_l3'],
    "team": row['team'], "game_date": row['date'], "filename": row['exchange_file'].name,
    "venue_id": venue['venue_id'] if venue else None, "match_time": row['start_time'],
    "video_filename": row['video_filename'],
  }
  rows, issues = build_ppr2_rows(data, base, names, ids, jerseys)
  if not rows:
    return refuse("the file has no rally that starts with a serve")

  # save as a CSV, like btd_files.ppr_data
  table = pd.DataFrame(rows, columns=ppr2_columns())
  media = anvil.BlobMedia("text/plain", table.to_csv(index=False).encode("utf-8"),
                          name=f"{match_name}_ppr2.csv")
  row['ppr2_data'] = media
  row['ppr2_date'] = datetime.now(timezone.utc)
  row['ppr2_errors'] = "\n".join(issues)
  row['ppr2_no_errors'] = len(issues)
  return {"ok": True, "errors": [], "issues": issues, "n_points": len(rows), "match_name": match_name}


@anvil.server.callable
def bi2_list_convertible_matches() -> list[dict]:
  """The matches that have a beach-cv export imported (so they can be converted), by name.
  Each is {"match_name", "ppr2_date"}; ppr2_date is None if it has not been converted yet."""
  require_internals()
  found = [{"match_name": r['match_name'], "ppr2_date": r['ppr2_date']}
           for r in app_tables.bi2_files.search() if r['exchange_file'] is not None]
  return sorted(found, key=lambda m: m["match_name"])


@anvil.server.callable
def bi2_get_ppr2_file(match_name: str) -> anvil.Media:
  """The converted PPR2 table as a .csv file to download (for checking it in a spreadsheet)."""
  require_internals()
  row = app_tables.bi2_files.get(match_name=match_name)
  if row is None or row['ppr2_data'] is None:
    raise anvil.server.PermissionDenied("This match has no PPR2 table yet. Convert it first.")
  return row['ppr2_data']
