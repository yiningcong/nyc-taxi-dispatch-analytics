"""Execute a pipeline function inside a KubernetesPodOperator container."""

import argparse
import importlib
import sys
from pathlib import Path
from src.db_interface.interface import DBInterface

# Ensure imports like `from src...` work when this script is executed by path.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="Run pipeline function")
    parser.add_argument("--pipeline-module", required=True)
    parser.add_argument("--pipeline-func", required=True)
    parser.add_argument("--write-output", default="true")
    return parser.parse_args()


def to_bool(value: str) -> bool:
    """Convert a string to a boolean value."""
    return value.lower() in {"1", "true", "yes", "y"}


def main() -> None:
    """Main entry point for running a pipeline function."""
    args = parse_args()
    module = importlib.import_module(args.pipeline_module)
    pipeline_func = getattr(module, args.pipeline_func)

    db = DBInterface.from_settings()
    try:
        result = pipeline_func(
            db_interface=db,
            write_output=to_bool(args.write_output),
        )
        record_count = len(result) if result is not None else 0
        print(
            {
                "status": "success",
                "pipeline_module": args.pipeline_module,
                "pipeline_func": args.pipeline_func,
                "record_count": record_count,
            }
        )
    finally:
        db.close()


if __name__ == "__main__":
    main()
