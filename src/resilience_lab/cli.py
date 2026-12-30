"""One entry point for the lab."""
import sys

USAGE = """usage: lab <command> [options]

  setup      download and verify the two pinned ClickHouse builds (Apple Silicon macOS)
  run        start a real local cluster, break it, repair it, write a report
  topology   check whether a topology survives losing any one failure domain
  plan       replay a synthetic scale-out decision offline

Use lab <command> --help for options."""


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    command = argv.pop(0) if argv else "--help"
    if command in ("-h", "--help"):
        print(USAGE)
        return 0
    if command == "setup":
        if argv:
            print("usage: lab setup   (no options)")
            return 0 if argv[0] in ("-h", "--help") else 2
        from .install import main as run
        return run()
    if command == "run":
        from .runner import main as run
    elif command == "topology":
        from .topology import main as run
    elif command == "plan":
        from .planner import main as run
    else:
        print(USAGE, file=sys.stderr)
        return 2
    return run(argv)
