"""
Timeouts for Beach Internals 2.0  (draft for Scott to adapt)

Two parts:
  1. find_pauses(rallies)      -> marks the pause BEFORE each rally (timeout, side switch, set break),
                                  stored on the first rally after the break
  2. timeout_report(rallies)   -> one row per timeout, plus a summary

The input is a list of rally rows, one per point, in match order, like the ppr2 rows.
Each row is a Python dict. The column names below are placeholders:
change them to the real ppr2 column names.

    {
      "rally": 14,            # 1, 2, 3 ... in match order
      "set": 1,               # set number (2.0 already works this out)
      "score_a": 12,          # team A score BEFORE this rally
      "score_b": 9,           # team B score BEFORE this rally
      "start_s": 1901.7,      # video time the rally starts (from the JSON)
      "end_s": 1912.3,        # video time the rally ends (from the JSON)
      "serving_team": "B",    # "A" or "B"
      "point_winner": "A",    # "A" or "B"
      "serve_outcome": "in_play",   # ace / error / in_play (from the serve action)
    }
"""

# ---------------------------------------------------------------
# Settings you can tune once you look at real matches
# ---------------------------------------------------------------
# Gaps are END OF RALLY TO NEXT SERVE (this rally's start_s minus the last rally's end_s).
# That is pure "dead time", so it does not depend on how long the rally was.
#
# Calibrated Dec 4, 2026 on two reviewed real matches (end-to-serve, seconds):
#                 normal      side switch   timeout / technical / set break
#   NCAA          16 - 37     27 - 53       93 - 170
#   FIVB          15 - 29     27 - 34       62 - 99
# Each cutoff sits in the empty space between the groups.
# Only 3 NCAA breaks so far: re-check these numbers as more matches come in.
CUTOFFS = {
    #          normal point   side-switch point
    "NCAA": {"gap": 65,      "switch_gap": 75},
    "FIVB": {"gap": 45,      "switch_gap": 50},
}
MAX_BREAKS_SET12 = 3    # sets 1 and 2: one technical + one timeout per team
MAX_BREAKS_SET3 = 2     # set 3: no technical timeout
SWITCH_EVERY = 7        # teams switch sides every 7 points in sets 1 and 2 ...
SWITCH_EVERY_SET3 = 5   # ... and every 5 points in set 3
TECH_TIMEOUT_AT = 21    # technical timeout at 21 combined points, sets 1 and 2 only


def find_pauses(rallies, league="NCAA"):
    """Add pause columns to every rally row (changes the rows in place).

    New columns:
      pause_before_s  seconds from the end of the last rally to this serve
      pause_type      "" (normal), "set_break", "technical", "timeout", "side_switch"
      pause_source    "auto"; "check" when a set has more long breaks than the rules allow;
                      becomes "reviewed" once someone confirms it in Resolve

    The pause goes on the FIRST rally AFTER the break, because it happened
    before that rally started (and reports ask "what happened next?").
    We do not record who called a timeout: the video and score can't tell us.
    """
    cut = CUTOFFS.get(league, CUTOFFS["NCAA"])
    previous = None
    for row in rallies:
        row["pause_before_s"] = None
        row["pause_type"] = ""
        row["pause_source"] = "auto"

        if previous is None:          # first rally of the match: nothing before it
            previous = row
            continue

        gap = row["start_s"] - previous["end_s"]        # end of last rally -> this serve
        row["pause_before_s"] = round(gap, 1)
        total = row["score_a"] + row["score_b"]   # combined score before this rally

        if row["set"] != previous["set"]:
            row["pause_type"] = "set_break"

        elif row["set"] in (1, 2) and total == TECH_TIMEOUT_AT and gap > cut["gap"]:
            # A long pause exactly at 21 combined points in set 1 or 2
            row["pause_type"] = "technical"

        elif total > 0 and total % switch_every(row["set"]) == 0:
            # Side-switch point: switching sides takes a bit longer than normal,
            # so only call it a timeout if the pause is clearly longer.
            # (A team CAN call a timeout at a side switch.)
            row["pause_type"] = "timeout" if gap > cut["switch_gap"] else "side_switch"

        elif gap > cut["gap"]:
            row["pause_type"] = "timeout"

        previous = row

    check_break_counts(rallies)
    return rallies


def check_break_counts(rallies):
    """Each set can have at most 3 long breaks (2 in set 3). If we find more,
    something else happened (injury, chasing a ball in practice, camera pause).
    We don't guess which one: every long break in that set is marked "check",
    so a person confirms them in Resolve."""
    for s in sorted({r["set"] for r in rallies}):
        breaks = [r for r in rallies
                  if r["set"] == s and r["pause_type"] in ("timeout", "technical")]
        limit = MAX_BREAKS_SET3 if s == 3 else MAX_BREAKS_SET12
        if len(breaks) > limit:
            for r in breaks:
                r["pause_source"] = "check"


def switch_every(set_number):
    return SWITCH_EVERY_SET3 if set_number == 3 else SWITCH_EVERY


def timeout_report(rallies, window=5):
    """One row per timeout, plus a summary.

    We don't know who called the timeout, so we look at it from the side of
    the team that was ON A RUN going into the break (the team that won the
    last point). Timeouts are usually called to stop a run, so the question is:
    did the run stop?

      run_team          team that won the last point before the break
      run_length        how many points in a row that team had won
      run_stopped       did the OTHER team win the first rally back? (True/False)
      other_won_next    points the other team won in the next `window` rallies
      first_serve_error did the first serve after the break miss?
    """
    rows = []
    for i, row in enumerate(rallies):
        if row["pause_type"] != "timeout" or i == 0:
            continue
        run_team = rallies[i - 1]["point_winner"]
        other = "B" if run_team == "A" else "A"

        # How long was the run going into the break?
        run = 0
        j = i - 1
        while j >= 0 and rallies[j]["point_winner"] == run_team and rallies[j]["set"] == row["set"]:
            run += 1
            j -= 1

        # The next few rallies in the same set, starting with the first one back
        after = [r for r in rallies[i:i + window] if r["set"] == row["set"]]

        rows.append({
            "rally": row["rally"],
            "set": row["set"],
            "score": f'{row["score_a"]}-{row["score_b"]}',
            "run_team": run_team,
            "run_length": run,
            "run_stopped": row["point_winner"] == other,
            "other_won_next": sum(1 for r in after if r["point_winner"] == other),
            "next_rallies": len(after),
            "first_serve_error": row["serve_outcome"] == "error",
            "source": row["pause_source"],
        })

    # Summary. Always show how many timeouts it is based on:
    # with about one timeout per team per set, small numbers can mislead.
    n = len(rows)
    summary = {}
    if n:
        summary = {
            "timeouts": n,
            "run_stopped_pct": round(100 * sum(1 for r in rows if r["run_stopped"]) / n),
            "other_team_points_after_pct": round(100 * sum(r["other_won_next"] for r in rows)
                                                 / max(1, sum(r["next_rallies"] for r in rows))),
            "avg_run_length": round(sum(r["run_length"] for r in rows) / n, 1),
            "first_serve_error_pct": round(100 * sum(1 for r in rows if r["first_serve_error"]) / n),
        }
    return rows, summary


# ---------------------------------------------------------------
# A tiny made-up test, so you can run this file on its own:  python3 timeouts.py
# ---------------------------------------------------------------
if __name__ == "__main__":
    import random
    random.seed(1)
    fake, t, a, b, s = [], 0.0, 0, 0, 1
    for n in range(1, 40):
        gap = 20
        if n == 15:            # pretend there was a timeout before rally 15
            gap = 110         # about a 90 s timeout plus the normal gap
        start = t + gap
        winner = "B" if 10 <= n < 15 else random.choice("AB")   # B on a run before it
        fake.append({"rally": n, "set": s, "score_a": a, "score_b": b,
                     "start_s": start, "end_s": start + 10,
                     "serving_team": "A", "point_winner": winner,
                     "serve_outcome": "in_play"})
        t = start + 10
        a, b = (a + 1, b) if winner == "A" else (a, b + 1)

    find_pauses(fake)
    for r in fake:
        if r["pause_type"]:
            print(r["rally"], r["pause_type"], r["pause_before_s"])
    detail, summary = timeout_report(fake)
    print(detail)
    print(summary)
