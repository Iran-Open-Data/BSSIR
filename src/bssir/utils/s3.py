"""Access keys of the mirrors."""
from __future__ import annotations

import logging


def read_token(mirror_name: str) -> dict[str, str]:
    """Return the access key and secret key of a mirror from 'tokens.toml'."""
    import tomllib  # needs Python 3.11

    try:
        with open("tokens.toml", "rb") as file:
            return tomllib.load(file)[mirror_name]
    except FileNotFoundError:
        logging.error(
            "Could not find 'tokens.toml'. Please ensure it is in the root directory."
        )
        raise
    except KeyError:
        logging.error(f"Token for mirror '{mirror_name}' not found in 'tokens.toml'.")
        raise
