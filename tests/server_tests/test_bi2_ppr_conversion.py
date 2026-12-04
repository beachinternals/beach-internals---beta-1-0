# Tests for the BI 2.0 conversion: beach-cv export (JSON) -> PPR2 rows.
# The sample match below is built from the real export you pasted (rallies 1-3), plus a 4th rally.
import json
from datetime import date

import anvil
import anvil.server
import anvil.users
import pytest
from anvil.tables import app_tables

from Beach_Internals_Application import bi2_ppr_conversion as conv

# --- fixture start (plain Python, no Anvil) ---------------------------------------------------------
SLOTS = ("A1", "A2", "B1", "B2")
# where the players stand: team A at the low-y end, team B at the high-y end
START = {"A1": (4.2, 0.9), "A2": (4.1, 6.6), "B1": (5.2, 12.0), "B2": (2.1, 12.2)}
# the names: pair A sorts A2 ("FAU 23 Amy") BEFORE A1 ("FAU 4 Zoe"), pair B sorts B2 before B1
NAMES = {"A1": "FAU 4 Zoe", "A2": "FAU 23 Amy", "B1": "STET 7 Bea", "B2": "STET 25 Cara"}
IDS = {"A1": "PLYR-a1", "A2": "PLYR-a2", "B1": "PLYR-b1", "B2": "PLYR-b2"}


def _players(shift_y=0.0):
  """Tracking data for all four players. A1 has a known velocity (0.5, -1.0) so rotation can be checked."""
  out = {}
  for slot in SLOTS:
    x, y = START[slot]
    out[slot] = {"x": x, "y": y + shift_y, "x_err": None, "y_err": 0.2, "vx": 0.5 if slot == "A1" else 0.1,
                 "vy": -1.0 if slot == "A1" else 0.2, "v_conf": None, "id": "anchored",
                 "in_air": False, "detected": True}
  return out


def _act(rally, n, kind, team, slot, outcome="in_play", ball=None, time=None, players=None, detail=None,
         conf=None):
  return {"rally": rally, "action": n, "action_id": rally * 100 + n, "type": kind, "time_s": time if time is not None else float(n),
          "team": team, "player": slot, "player_conf": "verified" if slot else None, "outcome": outcome,
          "ball": ({"x": ball[0], "y": ball[1], "z": ball[2], "x_err": None, "y_err": None, "z_err": None} if ball else None),
          "source": "reviewed", "conf": conf, "players": players or _players(), "detail": detail or {}}


def _landing(rally, n, outcome="in", ball=None):
  empty = {s: {k: None for k in ("x", "y", "x_err", "y_err", "vx", "vy", "v_conf", "id", "in_air", "detected")} for s in SLOTS}
  return {"rally": rally, "action": n, "action_id": rally * 100 + n, "type": "landing", "time_s": None if ball is None else 50.0,
          "team": None, "player": None, "player_conf": None, "outcome": outcome if ball else None, "conf": None,
          "ball": ({"x": ball[0], "y": ball[1], "z": 0.0, "x_err": None, "y_err": None, "z_err": None} if ball else None),
          "source": "auto", "players": _players() if ball else empty, "detail": {}}


def _sample_actions():
  r1 = [_act(1, 1, "serve", "A", "A1"),
        _act(1, 2, "receive", "B", "B2", ball=(3.56, 12.23, 0.89),
             detail={"pass_height": {"value": 4.22, "conf": None, "src": "ball"},
                     "pass_touch_posn": {"value": "left", "conf": None, "src": "pose"}}),
        _act(1, 3, "set", "B", "B1", detail={"set_type": {"value": "hand", "conf": None, "src": "pose"}}),
        _act(1, 4, "attack", "B", "B2", outcome="error"),
        _act(1, 5, "dig", "A", "A2"),                       # after the terminal touch: dropped
        _landing(1, 6, "in", ball=(1.73, 4.54))]
  r2 = [_act(2, 1, "serve", "A", "A1"),
        _act(2, 2, "receive", "B", "B2", ball=(2.94, 12.79, 1.59)),
        _act(2, 3, "set", "B", "B1", ball=(3.0, 8.58, 1.08)),
        _act(2, 4, "attack", "B", "B2"),
        _act(2, 5, "block", "A", "A2", ball=(1.25, 6.67, 2.78)),
        _act(2, 6, "dig", "A", "A2", ball=(0.39, 7.92, 1.53)),
        _act(2, 7, "free_ball", "A", "A1", ball=(0.94, 5.14, 1.13)),
        _act(2, 8, "free_ball_received", "B", "B2", ball=(1.39, 9.32, 0.62)),
        _act(2, 9, "set", "B", "B1", ball=(2.79, 8.73, 0.96)),
        _act(2, 10, "attack", "B", "B2", outcome="error", ball=(1.85, 6.93, 2.42)),
        _landing(2, 11, None, ball=None)]                   # an empty landing, as in the real file
  r3 = [_act(3, 1, "serve", "A", "A1"),
        _act(3, 2, "receive", "B", "B2", ball=(3.18, 12.41, 0.91)),
        _act(3, 3, "set", "B", "B1", ball=(3.75, 11.48, 1.49)),
        _act(3, 4, "attack", "B", "B2", outcome="kill"),
        _landing(3, 5, "in", ball=(6.0, 3.0))]
  # rally 4: team B serves from the HIGH-y end (y about 16.4), so the court is rotated
  far = {"B1": (5.0, 16.4), "B2": (2.1, 8.9), "A1": (4.2, 0.9), "A2": (4.1, 6.6)}
  far_players = _players()
  for slot, (x, y) in far.items():
    far_players[slot] = dict(far_players[slot], x=x, y=y)
  r4 = [_act(4, 1, "serve", "B", "B1", ball=(5.0, 16.4, 2.5), players=far_players),
        _act(4, 2, "receive", "A", "A1", ball=(3.0, 3.0, 0.9), players=far_players),
        _act(4, 3, "set", "A", "A2", ball=(3.2, 6.0, 1.2), players=far_players),
        _act(4, 4, "attack", "A", "A2", outcome="kill", ball=(3.5, 7.0, 2.4), players=far_players),
        _landing(4, 5, "in", ball=(2.0, 13.0))]
  return r1 + r2 + r3 + r4


def _sample_data(actions=None):
  actions = actions if actions is not None else _sample_actions()
  return {"header": {"schema_version": "0.3", "beach_cv_commit": "abc", "created_at": "2026-12-03T00:00:00",
                     "match_id": "3ad930b1-152c-4be0-8058-998817c1588a", "mode": "test", "review_status": "reviewed"},
          "match": {"match_id": "3ad930b1-152c-4be0-8058-998817c1588a", "source_match_id": "sample-match",
                    "final_set_scores": None, "players": {s: {"player_id": IDS[s], "jersey": 1} for s in SLOTS}},
          "rallies": [], "actions": actions, "flights": [], "flags": []}


BASE = {"league": "PL", "gender": "W", "year": "2040", "comp_l1": "Inter-Squad", "comp_l2": "NA", "comp_l3": None,
        "team": "INTERNALS", "game_date": date(2026, 10, 2), "filename": "x_bi2.json", "venue_id": None,
        "match_time": None, "video_filename": "video.mp4"}
JERSEYS = {"A1": "04", "A2": "23", "B1": "7", "B2": "25"}
# --- fixture end ------------------------------------------------------------------------------------


def _rows(actions=None):
  rows, issues = conv.build_ppr2_rows(_sample_data(actions), BASE, NAMES, IDS, JERSEYS)
  return rows, issues


# ---------------------------------------------------------------------------------------------------
# names and pair labels
# ---------------------------------------------------------------------------------------------------
def test_pairs_are_sorted_by_name_and_joined_with_one_space():
  labels, slot_of, ppr_names = conv.pair_labels(NAMES)
  assert labels["A"] == "FAU 23 Amy FAU 4 Zoe"          # "23" sorts before "4" as text
  assert labels["B"] == "STET 25 Cara STET 7 Bea"
  assert slot_of == {"A2": "a1", "A1": "a2", "B2": "b1", "B1": "b2"}
  assert ppr_names["a1"] == "FAU 23 Amy"


def test_the_row_carries_names_ids_and_jerseys_in_ppr_order():
  rows, _ = _rows()
  r = rows[0]
  assert (r["player_a1"], r["player_a2"]) == ("FAU 23 Amy", "FAU 4 Zoe")
  assert (r["player_a1_id"], r["player_a2_id"]) == ("PLYR-a2", "PLYR-a1")      # A2 sorts first
  assert (r["jersey_a1"], r["jersey_a2"]) == ("23", "04")                      # text, leading zero kept
  assert r["teama"] == "FAU 23 Amy FAU 4 Zoe" and r["teamb"] == "STET 25 Cara STET 7 Bea"
  assert r["serve_player"] == "FAU 4 Zoe" and r["pass_player"] == "STET 25 Cara"
  assert r["league"] == "PL" and r["team"] == "INTERNALS" and r["ppr2_version"] == conv.CONVERTER_VERSION


def test_video_id_is_the_match_id():
  rows, _ = _rows()
  assert rows[0]["video_id"] == rows[0]["match_id"] == "3ad930b1-152c-4be0-8058-998817c1588a"
  assert rows[0]["source_match_id"] == "sample-match"


# ---------------------------------------------------------------------------------------------------
# points, touches and the extra touches that are dropped
# ---------------------------------------------------------------------------------------------------
def test_one_row_per_rally_and_the_score_follows_the_winners():
  rows, issues = _rows()
  assert [r["rally_id"] for r in rows] == [1, 2, 3, 4]
  assert [r["point_no"] for r in rows] == [0, 1, 2, 3]            # starts at 0, as in 1.0
  assert [(r["a_score"], r["b_score"]) for r in rows] == [(1, 0), (2, 0), (2, 1), (3, 1)]
  assert [r["a_score_diff"] for r in rows] == [1, 2, 1, 2]
  assert {r["set"] for r in rows} == {1}
  winners = [r["point_winner"] for r in rows]
  assert winners == [rows[0]["teama"], rows[0]["teama"], rows[0]["teamb"], rows[0]["teama"]]
  assert not any(r["outcome_conflict"] for r in rows)
  assert issues == ["rally 4: last rally, winner taken from the terminal touch"]


def test_touches_after_the_terminal_touch_are_dropped():
  r = _rows()[0][0]
  assert r["dig_yn"] == "N" and r["dig_player"] is None           # the A2 dig after B's attack error
  assert r["att_yn"] == "Y" and r["point_outcome"] == "FBE"       # first-ball error by team B
  assert r["point_outcome_team"] == r["teamb"] and r["last_action_id"] == 104
  assert r["att_dest_x"] is None and r["att_dest_y"] is None      # we don't know where it really went


def test_a_block_a_dig_and_a_free_ball_in_transition():
  r = _rows()[0][1]
  assert (r["pass_yn"], r["set_yn"], r["att_yn"], r["dig_yn"]) == ("Y", "Y", "Y", "Y")
  assert r["dig_player"] == "FAU 23 Amy"                          # A2 dug (the block is not a dig)
  assert r["dig_action_id"] == 206
  # the later free ball / set / attack in transition are not recorded again
  assert r["set_action_id"] == 203 and r["att_action_id"] == 204
  assert r["point_outcome"] == "TE" and r["point_outcome_team"] == r["teamb"]


def test_first_ball_kill_gets_fbk():
  r = _rows()[0][2]
  assert r["point_outcome"] == "FBK" and r["point_outcome_team"] == r["teamb"]


def test_details_from_the_export_are_used():
  r = _rows()[0][0]
  assert r["pass_height"] == 4.22 and r["pass_touch_position"] == "left" and r["set_touch_type"] == "hand"


# ---------------------------------------------------------------------------------------------------
# positions: source, destination, nulls, rotation
# ---------------------------------------------------------------------------------------------------
def test_source_is_the_ball_else_the_player_and_it_is_said_which():
  r = _rows()[0][0]
  assert r["serve_src_from"] == "player"                           # the serve has no ball in the export
  assert (r["serve_src_x"], r["serve_src_y"]) == (4.2, pytest.approx(0.9 - 8))
  assert r["pass_src_from"] == "ball" and r["pass_ball_z"] == 0.89
  assert (r["pass_src_x"], r["pass_src_y"]) == (3.56, pytest.approx(12.23 - 8))
  assert r["set_src_from"] == "player"
  assert r["set_ball_z"] is None


def test_destination_is_the_next_touchs_source():
  r = _rows()[0][0]
  assert (r["serve_dest_x"], r["serve_dest_y"], r["serve_dest_t"]) == (r["pass_src_x"], r["pass_src_y"], r["pass_src_t"])
  assert (r["pass_dest_x"], r["pass_dest_y"]) == (r["set_src_x"], r["set_src_y"])
  assert (r["set_dest_x"], r["set_dest_y"]) == (r["att_src_x"], r["att_src_y"])
  r2 = _rows()[0][1]
  assert (r2["att_dest_x"], r2["att_dest_y"]) == (1.25, pytest.approx(6.67 - 8))      # the block
  assert (r2["dig_dest_x"], r2["dig_dest_y"]) == (0.94, pytest.approx(5.14 - 8))      # the free ball


def test_the_court_is_rotated_when_the_server_is_at_the_high_end():
  rows, _ = _rows()
  normal, rotated = rows[0], rows[3]
  assert normal["near_court"] is True and rotated["near_court"] is False
  assert rotated["serve_src_x"] == pytest.approx(8 - 5.0) and rotated["serve_src_y"] == pytest.approx(8 - 16.4)
  # the serve always ends up near y = -8
  assert normal["serve_src_y"] < -6 and rotated["serve_src_y"] < -6
  # the receiver (A1 at (3.0, 3.0)) is across the net: positive y after rotating
  assert rotated["pass_src_y"] == pytest.approx(8 - 3.0) and rotated["pass_src_x"] == pytest.approx(8 - 3.0)


def test_all_four_players_are_tracked_in_ppr_order_with_every_field():
  rows, _ = _rows()
  normal, rotated = rows[0], rows[3]
  # A1 is PPR slot a2 (see the sort). A1's velocity is (0.5, -1.0), reversed when the court is rotated.
  assert (normal["serve_a2_vx"], normal["serve_a2_vy"]) == (0.5, -1.0)
  assert (rotated["serve_a2_vx"], rotated["serve_a2_vy"]) == (-0.5, 1.0)
  assert normal["serve_a2_x"] == 4.2 and normal["serve_a2_y"] == pytest.approx(0.9 - 8)
  assert normal["serve_a2_id"] == "anchored" and normal["serve_a2_detected"] is True
  assert normal["serve_a2_in_air"] is False and normal["serve_a2_y_err"] == 0.2
  # a1 (= export A2) has the other velocity
  assert normal["serve_a1_vx"] == 0.1
  for slot in conv.PPR_SLOTS:
    for field in conv.TRACK_FIELDS:
      assert f"att_{slot}_{field}" in normal


def test_missing_data_stays_none_and_does_not_crash():
  actions = [_act(1, 1, "serve", "A", "A1", players={s: {k: None for k in conv.TRACK_FIELDS} for s in SLOTS}),
             _act(1, 2, "receive", "B", "B2", players={s: {k: None for k in conv.TRACK_FIELDS} for s in SLOTS},
                  outcome="error"),
             _landing(1, 3, None, ball=None)]
  rows, issues = _rows(actions)
  r = rows[0]
  assert r["serve_src_x"] is None and r["serve_src_y"] is None and r["serve_src_from"] is None
  assert r["pass_src_x"] is None and r["serve_a1_x"] is None and r["serve_a1_vx"] is None
  assert r["near_court"] is True                                  # no position at all: no rotation
  assert r["point_outcome"] == "TSE"                              # a receive error
  assert r["point_winner"] == r["teama"]                          # last rally, the terminal touch decides


# ---------------------------------------------------------------------------------------------------
# who won
# ---------------------------------------------------------------------------------------------------
def test_the_next_server_decides_and_a_disagreeing_terminal_touch_is_flagged():
  actions = [_act(1, 1, "serve", "A", "A1"), _act(1, 2, "receive", "B", "B2"),
             _act(1, 3, "attack", "B", "B2", outcome="error"),        # says: A won
             _landing(1, 4, "in", ball=(1, 2)),
             _act(2, 1, "serve", "B", "B1"), _act(2, 2, "receive", "A", "A1"),   # but B serves next: B won
             _act(2, 3, "attack", "A", "A2", outcome="kill"), _landing(2, 4, "in", ball=(3, 13))]
  rows, issues = _rows(actions)
  assert rows[0]["outcome_conflict"] is True
  assert rows[0]["point_winner"] == rows[0]["teamb"]
  assert (rows[0]["a_score"], rows[0]["b_score"]) == (0, 1)       # the score follows the next server
  assert rows[0]["point_outcome"] == "FBE"                        # the code still says what the touch said
  assert any("rally 1" in i and "serves next" in i for i in issues)


def test_a_point_with_no_terminal_touch_still_gets_a_winner_from_the_next_server():
  actions = [_act(1, 1, "serve", "A", "A1"), _act(1, 2, "receive", "B", "B2"), _landing(1, 3, None, ball=None),
             _act(2, 1, "serve", "B", "B1"), _act(2, 2, "receive", "A", "A1"),
             _act(2, 3, "attack", "A", "A2", outcome="kill")]
  rows, _ = _rows(actions)
  assert rows[0]["point_outcome"] is None and rows[0]["point_outcome_team"] is None
  assert rows[0]["point_winner"] == rows[0]["teamb"]
  assert rows[0]["outcome_conflict"] is False


def test_last_rally_falls_back_to_the_landing_then_to_nobody():
  # no terminal touch: the ball landed IN on team A's side (low y), A served from the low end -> B wins
  actions = [_act(1, 1, "serve", "A", "A1"), _act(1, 2, "receive", "B", "B2"), _landing(1, 3, "in", ball=(3, 2))]
  rows, issues = _rows(actions)
  assert rows[0]["point_winner"] == rows[0]["teamb"]
  assert any("landing" in i for i in issues)
  # nothing at all to go on: no winner, the score is not changed, and it says so
  actions = [_act(1, 1, "serve", "A", "A1"), _act(1, 2, "receive", "B", "B2"), _landing(1, 3, None, ball=None)]
  rows, issues = _rows(actions)
  assert rows[0]["point_winner"] is None and (rows[0]["a_score"], rows[0]["b_score"]) == (0, 0)
  assert any("nobody" in i for i in issues)


def test_a_rally_without_a_serve_is_skipped_with_a_note():
  rows, issues = _rows([_act(9, 1, "receive", "B", "B2"), _act(9, 2, "set", "B", "B1")])
  assert rows == [] and any("rally 9" in i for i in issues)


# ---------------------------------------------------------------------------------------------------
# counting points and sets
# ---------------------------------------------------------------------------------------------------
def test_sets_go_to_21_21_and_15_win_by_two():
  # set 3 here: A 8, B 8, A 2 -> 10-8, nobody at 15 yet, so it is still set 3
  winners = ["A"] * 21 + ["B"] * 21 + ["A"] * 8 + ["B"] * 8 + ["A", "A"]
  rows, finished = conv.score_points(winners)
  assert rows[20]["set"] == 1 and rows[20]["a_score"] == 21
  assert rows[21]["set"] == 2 and rows[21]["a_score"] == 0 and rows[21]["b_score"] == 1 and rows[21]["a_set_diff"] == 1
  assert rows[42]["set"] == 3 and rows[42]["a_set_diff"] == 0
  assert finished == [[21, 0], [0, 21], [10, 8]]
  # set 3 is over at 15, not 21
  rows, finished = conv.score_points(["A"] * 21 + ["B"] * 21 + ["B"] * 15)
  assert finished == [[21, 0], [0, 21], [0, 15]]
  assert rows[-1]["set"] == 3 and rows[-1]["b_score"] == 15


def test_win_by_two_in_every_set():
  # set 1: 20-20, then A, B, A, A -> 23-21
  winners = ["A"] * 20 + ["B"] * 20 + ["A", "B", "A", "A"]
  rows, finished = conv.score_points(winners)
  assert finished == [[23, 21]]
  assert rows[-1]["set"] == 1
  # set 3: 14-14 then A -> 15-14 is NOT over, then A -> 16-14 is
  winners = ["A"] * 21 + ["B"] * 21 + ["A"] * 14 + ["B"] * 14 + ["A", "A"]
  rows, finished = conv.score_points(winners)
  assert finished[-1] == [16, 14]


def test_unknown_winner_does_not_change_the_score():
  rows, finished = conv.score_points(["A", None, "B"])
  assert [(r["a_score"], r["b_score"]) for r in rows] == [(1, 0), (1, 0), (1, 1)]


def test_final_set_scores_in_the_file_are_checked_against_the_count():
  data = _sample_data()
  data["match"]["final_set_scores"] = [[21, 15], [21, 19]]
  rows, issues = conv.build_ppr2_rows(data, BASE, NAMES, IDS, JERSEYS)
  assert any("final_set_scores" in i for i in issues)


# ---------------------------------------------------------------------------------------------------
# columns
# ---------------------------------------------------------------------------------------------------
def test_every_row_has_exactly_the_ppr2_columns_with_no_duplicates():
  cols = conv.ppr2_columns()
  assert len(cols) == len(set(cols))
  for r in _rows()[0]:
    assert list(r.keys()) == cols
  for name in ("serve_src_x", "pass_yn", "att_player", "dig_dest_t", "point_outcome", "teama", "a_set_diff",
               "video_id", "point_winner", "outcome_conflict", "serve_a1_vx", "dig_a2_in_air", "att_conf_all"):
    assert name in cols


# ---------------------------------------------------------------------------------------------------
# the server function (reads and saves the bi2_files row)
# ---------------------------------------------------------------------------------------------------
def _admin():
  user = app_tables.users.add_row(email=f"ppr{len(list(app_tables.users.search()))}@example.com",
                                  enabled=True, team="INTERNALS")
  anvil.users.force_login(user)
  return user


def _seed_players():
  for slot, (team, number, short) in {"A1": ("FAU", "4", "Zoe"), "A2": ("FAU", "23", "Amy"),
                                      "B1": ("STET", "7", "Bea"), "B2": ("STET", "25", "Cara")}.items():
    app_tables.master_player.add_row(league="PL", gender="W", year="2040", team=team, number=number,
                                     shortname=short, fullname=short, player_uuid=IDS[slot])


def _seed_match(name, with_file=True, ids=None):
  ids = ids or IDS
  return app_tables.bi2_files.add_row(
    match_name=name, league="PL", gender="W", year="2040", team="INTERNALS", date=date(2026, 10, 2),
    comp_l1="Inter-Squad", comp_l2="NA", venue=None, start_time=None, video_filename="video.mp4",
    player_a1=ids["A1"], player_a2=ids["A2"], player_b1=ids["B1"], player_b2=ids["B2"],
    jersey_a1="04", jersey_a2="23", jersey_b1="7", jersey_b2="25",
    exchange_file=(anvil.BlobMedia("application/json", json.dumps(_sample_data()).encode(), name=f"{name}_bi2.json")
                   if with_file else None))


def test_convert_saves_the_ppr2_csv_on_the_row():
  import io
  import pandas as pd
  _admin()
  _seed_players()
  row = _seed_match("conv-ok")
  result = anvil.server.call("bi2_convert_to_ppr2", "conv-ok")
  assert result["ok"] and result["n_points"] == 4 and result["errors"] == []
  row = app_tables.bi2_files.get(match_name="conv-ok")
  assert row["ppr2_date"] is not None
  assert row["ppr2_no_errors"] == len(result["issues"]) == 1
  assert row["ppr2_errors"] == "\n".join(result["issues"])
  assert row["ppr2_data"].name == "conv-ok_ppr2.csv"
  table = pd.read_csv(io.BytesIO(row["ppr2_data"].get_bytes()))
  assert list(table.columns) == conv.ppr2_columns()
  assert len(table) == 4
  assert list(table["a_score"]) == [1, 2, 2, 3]
  assert table.loc[0, "teama"] == "FAU 23 Amy FAU 4 Zoe"
  assert table.loc[0, "team"] == "INTERNALS"
  assert pd.isna(table.loc[0, "att_dest_x"])                       # missing stays empty, not 0


def test_convert_can_be_run_again_and_replaces_the_table():
  _admin()
  _seed_players()
  _seed_match("conv-twice")
  anvil.server.call("bi2_convert_to_ppr2", "conv-twice")
  first = app_tables.bi2_files.get(match_name="conv-twice")["ppr2_date"]
  anvil.server.call("bi2_convert_to_ppr2", "conv-twice")
  assert app_tables.bi2_files.get(match_name="conv-twice")["ppr2_date"] >= first
  assert len(list(app_tables.bi2_files.search(match_name="conv-twice"))) == 1


def test_convert_refuses_when_there_is_nothing_to_convert():
  _admin()
  _seed_players()
  _seed_match("conv-nofile", with_file=False)
  assert not anvil.server.call("bi2_convert_to_ppr2", "no-such-match")["ok"]
  result = anvil.server.call("bi2_convert_to_ppr2", "conv-nofile")
  assert not result["ok"] and "no beach-cv file" in result["errors"][0]
  assert app_tables.bi2_files.get(match_name="conv-nofile")["ppr2_data"] is None


def test_convert_names_the_player_it_cannot_find_and_saves_nothing():
  _admin()
  _seed_players()
  _seed_match("conv-noplayer", ids=dict(IDS, B2="PLYR-ghost"))
  result = anvil.server.call("bi2_convert_to_ppr2", "conv-noplayer")
  assert not result["ok"] and any("B2" in e and "PLYR-ghost" in e for e in result["errors"])
  assert app_tables.bi2_files.get(match_name="conv-noplayer")["ppr2_data"] is None


def test_convert_is_refused_for_other_teams():
  user = app_tables.users.add_row(email="ppr-other@example.com", enabled=True, team="SOMEONE")
  anvil.users.force_login(user)
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call("bi2_convert_to_ppr2", "x")


def test_list_matches_and_download_the_converted_file():
  import io
  import pandas as pd
  _admin()
  _seed_players()
  _seed_match("conv-listed")
  _seed_match("conv-nofile2", with_file=False)
  names = [m["match_name"] for m in anvil.server.call("bi2_list_convertible_matches")]
  assert "conv-listed" in names and "conv-nofile2" not in names
  assert names == sorted(names)
  assert [m for m in anvil.server.call("bi2_list_convertible_matches") if m["match_name"] == "conv-listed"][0]["ppr2_date"] is None
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call("bi2_get_ppr2_file", "conv-listed")           # not converted yet
  anvil.server.call("bi2_convert_to_ppr2", "conv-listed")
  assert [m for m in anvil.server.call("bi2_list_convertible_matches") if m["match_name"] == "conv-listed"][0]["ppr2_date"] is not None
  table = pd.read_csv(io.BytesIO(anvil.server.call("bi2_get_ppr2_file", "conv-listed").get_bytes()))
  assert len(table) == 4


def test_list_and_download_are_refused_for_other_teams():
  user = app_tables.users.add_row(email="ppr-other2@example.com", enabled=True, team="SOMEONE")
  anvil.users.force_login(user)
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call("bi2_list_convertible_matches")
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call("bi2_get_ppr2_file", "x")


# ---------------------------------------------------------------------------------------------------
# pauses through the whole conversion
# ---------------------------------------------------------------------------------------------------
def _sample_with_times(final_set_scores):
  """The 4-rally sample with rally times: a 90 s pause before rally 3, 20 s before the others."""
  data = _sample_data()
  data["match"]["league_gender_year"] = "NCAA|W|2040"
  data["match"]["final_set_scores"] = final_set_scores
  data["rallies"] = [{"rally": 1, "start_s": 100.0, "end_s": 110.0}, {"rally": 2, "start_s": 130.0, "end_s": 140.0},
                     {"rally": 3, "start_s": 230.0, "end_s": 240.0}, {"rally": 4, "start_s": 260.0, "end_s": 270.0}]
  return data


def test_a_practice_match_has_no_pause_columns_filled():
  data = _sample_with_times(None)                     # final_set_scores is null: an inter-squad / practice match
  rows, _ = conv.build_ppr2_rows(data, BASE, NAMES, IDS, JERSEYS)
  for r in rows:
    assert r["pause_before_s"] is None and r["pause_type"] is None
    assert r["pause_source"] is None and r["timeout_called_by"] is None


def test_a_match_with_final_scores_gets_pauses_from_the_rallies_list():
  data = _sample_with_times([[21, 5]])
  rows, _ = conv.build_ppr2_rows(data, BASE, NAMES, IDS, JERSEYS)
  assert [r["pause_before_s"] for r in rows] == [None, 20.0, 90.0, 20.0]
  assert [r["pause_type"] for r in rows] == [None, None, "timeout", None]
  assert rows[2]["pause_source"] == "auto"
  assert rows[2]["timeout_called_by"] is None         # only 2 points before it in this set: too few to tell


def test_a_match_with_final_scores_but_no_rally_times_has_no_pauses():
  data = _sample_with_times([[21, 5]])
  data["rallies"] = []
  rows, _ = conv.build_ppr2_rows(data, BASE, NAMES, IDS, JERSEYS)
  assert all(r["pause_before_s"] is None and r["pause_type"] is None for r in rows)
