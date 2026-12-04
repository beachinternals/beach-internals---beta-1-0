# Tests for the BI 2.0 pause logic (timeouts, technicals, side switches, set breaks).
# The matches below are made up, but they rebuild the hand-checked results you gave:
#   NCAA:  set 1 technical at 10-11 (110 s), timeout at 14-18 (93 s), set 2 starts with a set break,
#          and a 53 s pause at 7-7 in set 2 is a side switch, NOT a timeout.
#   FIVB:  exactly 3 long breaks per set: set 1 technical 13-8, timeouts 18-11 and 20-13;
#          set 2 timeout 6-2, technical 12-9, timeout 16-14.
from Beach_Internals_Application import bi2_ppr_conversion as conv

TEAM_A, TEAM_B = "PAIR A", "PAIR B"


def _make(winners, gaps=None, default_gap=20.0, conflicts=()):
  """Rows and rallies for a made-up match.
  winners:   "A", "B" or None for every point, in order
  gaps:      {(set, combined score before the rally): seconds of pause before that rally}
  conflicts: indexes of rallies whose terminal touch disagreed with the next server"""
  gaps = gaps or {}
  scored, _ = conv.score_points(winners)
  rows, rallies, clock = [], [], 0.0
  for i, (winner, entry) in enumerate(zip(winners, scored)):
    if i == 0 or scored[i - 1]["set"] != entry["set"]:
      before = 0
    else:
      before = scored[i - 1]["a_score"] + scored[i - 1]["b_score"]
    gap = 0.0 if i == 0 else gaps.get((entry["set"], before), default_gap)
    start = clock + gap
    clock = start + 10.0
    rows.append({"rally_id": i + 1, "set": entry["set"], "a_score": entry["a_score"], "b_score": entry["b_score"],
                 "point_winner": {"A": TEAM_A, "B": TEAM_B}.get(winner), "outcome_conflict": i in conflicts,
                 "teama": TEAM_A, "teamb": TEAM_B,
                 "pause_before_s": None, "pause_type": None, "pause_source": None, "timeout_called_by": None})
    rallies.append({"rally": i + 1, "start_s": start, "end_s": clock})
  return rows, rallies


def _walk(*states):
  """Winners that take a set from score to score: _walk((0, 0), (10, 11)) = A wins 10, B wins 11."""
  winners = []
  for (a0, b0), (a1, b1) in zip(states, states[1:]):
    winners += ["A"] * (a1 - a0) + ["B"] * (b1 - b0)
  return winners


def _at(rows, set_no, total_before):
  """The row of the rally played at this set and combined score (before the rally)."""
  for i, row in enumerate(rows):
    before = 0 if i == 0 or rows[i - 1]["set"] != row["set"] else rows[i - 1]["a_score"] + rows[i - 1]["b_score"]
    if row["set"] == set_no and before == total_before:
      return row
  raise AssertionError(f"no rally at set {set_no}, combined score {total_before}")


def _types(rows):
  return {(r["set"], i): r["pause_type"] for i, r in enumerate(rows) if r["pause_type"]}


def _run(winners, gaps=None, league="NCAA|W|2027", conflicts=()):
  rows, rallies = _make(winners, gaps, conflicts=conflicts)
  conv.find_pauses(rows, rallies, league)
  return rows


# ---------------------------------------------------------------------------------------------------
# the two matches checked by hand
# ---------------------------------------------------------------------------------------------------
def test_ncaa_match_technical_timeout_set_break_and_side_switch():
  set1 = (_walk((0, 0), (10, 11))
          + ["A", "A", "A", "B", "B", "A", "B", "B", "B", "B", "B"]       # 10-11 -> 14-18, B won the last 5
          + _walk((14, 18), (14, 21)))
  set2 = ["A", "B"] * 7 + ["A"] * 14                                        # 7-7, then 21-7
  rows = _run(set1 + set2, {(1, 21): 110, (1, 32): 93, (2, 0): 200, (2, 14): 53})

  technical = _at(rows, 1, 21)                                  # 10-11
  assert (technical["pause_type"], technical["pause_before_s"], technical["pause_source"]) == ("technical", 110.0, "auto")
  timeout = _at(rows, 1, 32)                                    # 14-18
  assert (timeout["pause_type"], timeout["pause_before_s"], timeout["pause_source"]) == ("timeout", 93.0, "auto")
  assert timeout["timeout_called_by"] == TEAM_A                 # B won all of the last 5, so A called it
  first_of_set_2 = _at(rows, 2, 0)
  assert (first_of_set_2["pause_type"], first_of_set_2["pause_before_s"]) == ("set_break", 200.0)
  switch = _at(rows, 2, 14)                                     # 7-7 in set 2, 53 s
  assert (switch["pause_type"], switch["pause_before_s"]) == ("side_switch", 53.0)
  assert switch["timeout_called_by"] is None
  # the only long breaks in the match are the technical and the one timeout
  assert sorted(r["pause_type"] for r in rows if r["pause_type"] in ("technical", "timeout")) == ["technical", "timeout"]
  assert all(r["pause_source"] in (None, "auto") for r in rows)
  assert rows[0]["pause_type"] is None and rows[0]["pause_before_s"] is None      # the first rally has nothing before it


def test_fivb_match_has_exactly_three_long_breaks_in_each_set():
  set1 = _walk((0, 0), (13, 8), (18, 11), (20, 13), (21, 13))
  set2 = _walk((0, 0), (6, 2), (12, 9), (16, 14), (21, 14))
  gaps = {(1, 21): 70, (1, 29): 62, (1, 33): 62, (2, 0): 100, (2, 8): 62, (2, 21): 70, (2, 30): 62}
  rows = _run(set1 + set2, gaps, league="FIVB|M|2025")
  expected = {(1, 21): "technical", (1, 29): "timeout", (1, 33): "timeout",           # 13-8, 18-11, 20-13
              (2, 8): "timeout", (2, 21): "technical", (2, 30): "timeout"}           # 6-2, 12-9, 16-14
  for (set_no, total), kind in expected.items():
    assert _at(rows, set_no, total)["pause_type"] == kind, (set_no, total)
  for set_no in (1, 2):
    long_breaks = [r for r in rows if r["set"] == set_no and r["pause_type"] in ("technical", "timeout")]
    assert len(long_breaks) == 3
    assert all(r["pause_source"] == "auto" for r in long_breaks)       # 3 is the limit: no "check"


# ---------------------------------------------------------------------------------------------------
# the technical timeout and the window
# ---------------------------------------------------------------------------------------------------
def _alternate(n):
  return ["A", "B"] * (n // 2)


def test_technical_is_found_in_the_window_when_the_score_is_a_little_off():
  winners = _alternate(30)
  assert _at(_run(winners, {(1, 22): 100}), 1, 22)["pause_type"] == "technical"
  assert _at(_run(winners, {(1, 20): 100}), 1, 20)["pause_type"] == "technical"
  assert _at(_run(winners, {(1, 21): 100}), 1, 21)["pause_type"] == "technical"


def test_the_rally_closest_to_21_gets_the_technical_and_the_other_is_a_timeout():
  rows = _run(_alternate(30), {(1, 21): 80, (1, 22): 100})
  assert _at(rows, 1, 21)["pause_type"] == "technical"
  assert _at(rows, 1, 22)["pause_type"] == "timeout"
  rows = _run(_alternate(30), {(1, 20): 90, (1, 22): 100})              # equally close: the longer gap wins
  assert _at(rows, 1, 22)["pause_type"] == "technical" and _at(rows, 1, 20)["pause_type"] == "timeout"


def test_no_technical_outside_the_window_or_with_a_short_gap():
  rows = _run(_alternate(30), {(1, 19): 100, (1, 23): 100})
  assert _at(rows, 1, 19)["pause_type"] == "timeout" and _at(rows, 1, 23)["pause_type"] == "timeout"
  assert not [r for r in rows if r["pause_type"] == "technical"]
  rows = _run(_alternate(30), {(1, 21): 30})                            # 21 is also a side-switch point
  assert _at(rows, 1, 21)["pause_type"] == "side_switch"
  assert not [r for r in rows if r["pause_type"] == "technical"]


def test_set_3_has_no_technical_and_switches_every_five_points():
  winners = ["A"] * 21 + ["B"] * 21 + _alternate(26)                    # sets 1 and 2, then 13-13 in set 3
  rows = _run(winners, {(2, 0): 100, (3, 0): 100, (3, 21): 100})
  assert _at(rows, 3, 0)["pause_type"] == "set_break"
  assert _at(rows, 3, 21)["pause_type"] == "timeout"                    # NOT a technical
  assert not [r for r in rows if r["set"] == 3 and r["pause_type"] == "technical"]
  for total in (5, 10, 15, 20):
    assert _at(rows, 3, total)["pause_type"] == "side_switch", total
  assert _at(rows, 3, 7)["pause_type"] is None                          # 7 is a switch only in sets 1 and 2


def test_side_switch_is_a_timeout_only_when_clearly_longer():
  rows = _run(_alternate(30), {(1, 7): 70, (1, 14): 80, (1, 28): 75})   # NCAA switch cutoff is 75, "over" it
  assert _at(rows, 1, 7)["pause_type"] == "side_switch"                 # 70: not over
  assert _at(rows, 1, 14)["pause_type"] == "timeout"                    # 80: over
  assert _at(rows, 1, 28)["pause_type"] == "side_switch"                # exactly 75: not over
  assert _at(rows, 1, 6)["pause_type"] is None                          # a normal point with a normal gap


def test_a_normal_point_is_a_timeout_only_when_over_the_cutoff():
  rows = _run(_alternate(30), {(1, 3): 65, (1, 4): 66})                 # NCAA cutoff is 65
  assert _at(rows, 1, 3)["pause_type"] is None
  assert _at(rows, 1, 4)["pause_type"] == "timeout"


# ---------------------------------------------------------------------------------------------------
# leagues
# ---------------------------------------------------------------------------------------------------
def test_the_cutoffs_depend_on_the_league_and_unknown_leagues_use_ncaa():
  winners, gaps = _alternate(30), {(1, 3): 55}
  assert _at(_run(winners, gaps, "FIVB|M|2025"), 1, 3)["pause_type"] == "timeout"     # 55 > 45
  assert _at(_run(winners, gaps, "NCAA|W|2027"), 1, 3)["pause_type"] is None          # 55 < 65
  assert _at(_run(winners, gaps, "SOMETHING|W|2027"), 1, 3)["pause_type"] is None     # falls back to NCAA
  assert _at(_run(winners, gaps, None), 1, 3)["pause_type"] is None
  assert _at(_run(winners, gaps, ""), 1, 3)["pause_type"] is None


# ---------------------------------------------------------------------------------------------------
# "check": too many long breaks, or a score we are not sure of
# ---------------------------------------------------------------------------------------------------
def test_too_many_long_breaks_in_a_set_marks_every_long_break_check():
  gaps = {(1, 10): 100, (1, 17): 100, (1, 25): 100, (1, 33): 100, (1, 7): 30}
  rows = _run(_alternate(40), gaps)
  long_breaks = [r for r in rows if r["set"] == 1 and r["pause_type"] in ("technical", "timeout")]
  assert len(long_breaks) == 4
  assert all(r["pause_source"] == "check" for r in long_breaks)
  assert _at(rows, 1, 7)["pause_source"] == "auto"                      # a side switch is not a long break


def test_set_3_allows_only_two_long_breaks():
  winners = ["A"] * 21 + ["B"] * 21 + _alternate(26)
  rows = _run(winners, {(3, 3): 100, (3, 8): 100})
  assert all(r["pause_source"] == "auto" for r in rows if r["pause_type"] == "timeout")
  rows = _run(winners, {(3, 3): 100, (3, 8): 100, (3, 12): 100})
  assert [r["pause_source"] for r in rows if r["set"] == 3 and r["pause_type"] == "timeout"] == ["check"] * 3


def test_an_unsure_score_marks_later_pauses_in_that_set_check():
  winners = ["A"] * 21 + _alternate(16)                                  # set 1 is 21-0; set 2 is 8-8 after 16 points
  gaps = {(1, 0): 20, (2, 0): 100, (2, 10): 100, (2, 12): 100}
  rows = _run(winners, gaps, conflicts=(3,))                            # a conflict in set 1 only
  assert _at(rows, 2, 10)["pause_source"] == "auto"                     # the conflict was in the other set
  rows = _run(winners, {(1, 10): 100, (2, 10): 100}, conflicts=(3,))
  assert _at(rows, 1, 10)["pause_source"] == "check"                    # after the conflict, same set
  rows = _run(winners, {(1, 2): 100}, conflicts=(3,))
  assert _at(rows, 1, 2)["pause_source"] == "auto"                      # before the conflict


def test_a_point_with_no_winner_also_makes_the_score_unsure():
  winners = _alternate(6) + [None] + _alternate(8)
  rows = _run(winners, {(1, 4): 100, (1, 10): 100})
  assert _at(rows, 1, 4)["pause_source"] == "auto"
  assert _at(rows, 1, 10)["pause_source"] == "check"


# ---------------------------------------------------------------------------------------------------
# who called the timeout
# ---------------------------------------------------------------------------------------------------
def test_the_team_that_won_fewer_of_the_last_five_points_called_the_timeout():
  rows = _run(["B"] * 5 + ["A"] * 2 + ["B"], {(1, 5): 100})              # B won all of the last 5 before it
  assert _at(rows, 1, 5)["timeout_called_by"] == TEAM_A
  rows = _run(["A", "B", "B", "A", "A", "A"] + ["B"] * 3, {(1, 6): 100})   # last 5: B A A A ... see below
  assert _at(rows, 1, 6)["timeout_called_by"] == TEAM_B                  # A won 4 of the last 5


def test_a_tie_gives_no_caller():
  rows = _run(["A", "B", "A", "B", "A"], {(1, 4): 100})
  assert _at(rows, 1, 4)["pause_type"] == "timeout"
  assert _at(rows, 1, 4)["timeout_called_by"] is None


def test_too_few_points_gives_no_caller_and_three_is_enough():
  rows = _run(["B", "B", "A", "A"], {(1, 2): 100})
  assert _at(rows, 1, 2)["pause_type"] == "timeout" and _at(rows, 1, 2)["timeout_called_by"] is None
  rows = _run(["A", "A", "B", "A"], {(1, 3): 100})
  assert _at(rows, 1, 3)["timeout_called_by"] == TEAM_B


def test_points_with_no_winner_are_left_out_of_the_count():
  # (a point with no winner does not move the score, so the 6th rally is played at a combined score of 3)
  rows = _run(["B", "B", None, None, "B", "A"], {(1, 3): 100})
  assert _at(rows, 1, 3)["pause_type"] == "timeout"
  assert _at(rows, 1, 3)["timeout_called_by"] == TEAM_A                  # B, B, B counted: A won fewer
  rows = _run(["B", None, None, None, "B", "A"], {(1, 2): 100})
  assert _at(rows, 1, 2)["pause_type"] == "timeout"
  assert _at(rows, 1, 2)["timeout_called_by"] is None                    # only 2 points counted


def test_only_points_from_the_same_set_count():
  rows = _run(["A"] * 21 + ["B", "B", "A"], {(2, 0): 100, (2, 2): 100})
  assert _at(rows, 2, 2)["pause_type"] == "timeout"
  assert _at(rows, 2, 2)["timeout_called_by"] is None                    # only 2 points in this set, the 21 before don't count


def test_only_timeouts_get_a_caller():
  rows = _run(_alternate(30), {(1, 21): 110, (1, 7): 30})
  for row in rows:
    if row["pause_type"] != "timeout":
      assert row["timeout_called_by"] is None


# ---------------------------------------------------------------------------------------------------
# missing data
# ---------------------------------------------------------------------------------------------------
def test_missing_times_give_no_gap_and_no_pause_type_but_a_set_break_is_still_known():
  winners = ["A"] * 21 + ["B"] * 5
  rows, rallies = _make(winners, {(2, 0): 100, (1, 5): 100})
  rallies[5]["start_s"] = None                                           # rally 6 has no start time
  rallies[20]["end_s"] = None                                            # rally 21 has no end time
  conv.find_pauses(rows, rallies, "NCAA|W|2027")
  assert rows[5]["pause_before_s"] is None and rows[5]["pause_type"] is None     # rally 6 has no start: gap unknown
  assert rows[6]["pause_before_s"] is not None                           # rally 7 only needs rally 6's END, which is there
  assert rows[21]["pause_before_s"] is None                              # rally 21 has no end: the gap before rally 22 is unknown
  assert rows[21]["pause_type"] == "set_break"                           # but the set changed, so it is still a set break


def test_a_rally_missing_from_the_rallies_list_gives_no_gap():
  rows, rallies = _make(_alternate(10))
  conv.find_pauses(rows, [r for r in rallies if r["rally"] != 5], "NCAA|W|2027")
  assert rows[4]["pause_before_s"] is None and rows[5]["pause_before_s"] is None


def test_an_empty_match_or_a_single_rally_is_fine():
  assert conv.find_pauses([], [], "NCAA|W|2027") == []
  rows, rallies = _make(["A"])
  conv.find_pauses(rows, rallies, "NCAA|W|2027")
  assert rows[0]["pause_type"] is None and rows[0]["pause_before_s"] is None


def test_running_it_twice_gives_the_same_result():
  rows, rallies = _make(["A", "B", "A", "B", "A", "A"], {(1, 4): 100})
  conv.find_pauses(rows, rallies, "NCAA|W|2027")
  first = [dict(r) for r in rows]
  conv.find_pauses(rows, rallies, "NCAA|W|2027")
  assert rows == first


# ---------------------------------------------------------------------------------------------------
# the plain-English list, and the columns
# ---------------------------------------------------------------------------------------------------
def test_describe_pauses_lists_set_score_gap_and_type():
  set1 = _walk((0, 0), (10, 11)) + _walk((10, 11), (10, 21))
  rows = _run(set1 + _alternate(4), {(1, 21): 110, (2, 0): 200})
  lines = conv.describe_pauses(rows)
  assert "set 1, rally 22, score before 10-11: technical, 110.0 s" in lines
  assert any(line.startswith("set 2, rally 32, score before 0-0: set_break, 200.0 s") for line in lines)
  assert conv.describe_pauses(_run(_alternate(4))) == []


def test_the_pause_columns_are_in_the_ppr2_columns():
  columns = conv.ppr2_columns()
  for name in ("pause_before_s", "pause_type", "pause_source", "timeout_called_by"):
    assert name in columns
  assert len(columns) == len(set(columns))
