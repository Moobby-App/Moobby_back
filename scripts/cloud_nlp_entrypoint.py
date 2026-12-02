"""Compatibility entrypoint for the earlier Cloud Run preparation."""
from nlp_entrypoint import *  # noqa: F403

if __name__ == "__main__":
    raise SystemExit(main())
