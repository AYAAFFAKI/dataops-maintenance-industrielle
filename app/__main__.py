"""Point d'entrée ``python -m app`` de l'application locale."""

import sys

from app import create_app
from app.config import CHEMIN_BD_DEFAUT, FLASK_HOST, FLASK_PORT
from app.database import initialiser_base_application


def main() -> int:
    """Initialise SQLite puis lance Flask sans debug ni reloader."""
    initialiser_base_application(CHEMIN_BD_DEFAUT)
    try:
        application = create_app()
    except RuntimeError as exc:
        print(f"Erreur de configuration : {exc}", file=sys.stderr)
        return 2

    application.run(
        host=FLASK_HOST,
        port=FLASK_PORT,
        debug=False,
        use_reloader=False,
        threaded=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
