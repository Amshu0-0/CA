# The failure drill: cut the WireGuard tunnel, wait, bring it back, and check that every event arrived exactly once.
#
#   make drill-tunnel                                          the default: 3 minutes without a tunnel, 20 events per second
#   make drill-tunnel DRILL_ARGS="--outage 600"                a longer outage (10 minutes)
#   make drill-tunnel DRILL_ARGS="--outage 120 --rate 50"      a shorter outage, more events
#
# The steps, the checks and the program are in scripts/drilllib.py (the unit tests run the same program against a made-up site). This file only
# reads the options, runs the drill, and saves what was printed:
#   evidence/drill-tunnel-<run>.txt    the timeline and the result, as printed (public addresses replaced by placeholders)
#   evidence/drill-tunnel-<run>.json   the same numbers, for the runbook and the report
#
# The exit code is 0 only when the drill passed. If the drill stops half way, it brings the tunnel back up before it ends.

import argparse
import json
import sys
import traceback
from datetime import datetime, timezone

import ca4lib as lib
import drilllib
import edge


def main():
    parser = argparse.ArgumentParser(description="Cut the WireGuard tunnel for a while and check that no event is lost or stored twice.")
    parser.add_argument("--outage", type=int, default=180, help="seconds the tunnel stays down (default 180, at least " + str(drilllib.OUTAGE_MIN) + ")")
    parser.add_argument("--rate", type=float, default=20, help="events per second (default 20)")
    parser.add_argument("--total", type=int, default=0, help="events in the run (default: enough for the warm-up, the outage and 60 seconds after it)")
    parser.add_argument("--run", help="name of the run (default: drill-MMDD-HHMMSS)")
    parser.add_argument("--warmup", type=int, default=20, help="seconds of normal traffic before the cut (default 20)")
    parser.add_argument("--drain-timeout", type=int, default=600, help="seconds the edge disk may take to empty after the restore (default 600)")
    parser.add_argument("--no-save", action="store_true", help="do not save the evidence files")
    args = parser.parse_args()

    run_id = args.run or "drill-" + datetime.now(timezone.utc).strftime("%m%d-%H%M%S")

    try:
        plan = drilllib.Plan(run_id=run_id, rate=args.rate, outage=args.outage, warmup=args.warmup, total=args.total, drain_timeout=args.drain_timeout)
    except ValueError as problem:
        print("FAILED: " + str(problem))
        sys.exit(2)

    try:
        edge.addresses()
        edge.say("FAILURE DRILL: the WireGuard tunnel is cut  " + datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"))
        edge.say("Edge laptop <-> cloud gateway (UDP " + lib.config_file("wireguard_port", "51820") + "). The producer on the laptop keeps its events on disk while the tunnel is down.")
        edge.say()
        result = drilllib.run_drill(drilllib.RealSite(), plan, edge.say)
    except lib.Fail as problem:
        print("\nFAILED: " + str(problem))
        sys.exit(1)
    except Exception:
        traceback.print_exc()
        print("\nFAILED: the script itself broke (see the error above). Paste it to your assistant. If the tunnel is down, bring it back:  make tunnel-up")
        sys.exit(1)

    if not args.no_save:
        folder = lib.ROOT / "evidence"
        folder.mkdir(exist_ok=True)
        (folder / ("drill-tunnel-" + run_id + ".txt")).write_text("\n".join(edge.TRANSCRIPT) + "\n")
        (folder / ("drill-tunnel-" + run_id + ".json")).write_text(json.dumps(result, indent=2, default=str) + "\n")
        print("(saved in evidence/drill-tunnel-" + run_id + ".txt and .json)")

    sys.exit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
