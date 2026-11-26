"""Re-pull existing users (profile, updates, rating distribution, Year in Books). Preview by default; see --help."""
import sys
from guide2kulchur.pipeline.repull import main

if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
