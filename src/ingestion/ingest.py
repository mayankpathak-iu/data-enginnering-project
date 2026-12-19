
from pathlib import Path
import shutil
import logging


# Project directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Data directories
SOURCE_DIR = PROJECT_ROOT / "data" / "source"
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


def ingest_file(file_name: str) -> Path:
    """
    Copy a source Parquet file into the Bronze layer.

    Args:
        file_name: Name of the TLC Parquet file.

    Returns:
        Path to the ingested Bronze file.
    """

    source_file = SOURCE_DIR / file_name
    bronze_file = BRONZE_DIR / file_name

    # Validate source file
    if not source_file.exists():
        raise FileNotFoundError(
            f"Source file not found: {source_file}"
        )

    if source_file.stat().st_size == 0:
        raise ValueError(
            f"Source file is empty: {source_file}"
        )

    # Create Bronze directory if necessary
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)

    # Avoid unnecessary duplicate copies
    if bronze_file.exists():
        if (
            source_file.stat().st_size
            == bronze_file.stat().st_size
        ):
            logger.info(
                "File already exists in Bronze: %s",
                bronze_file
            )
            return bronze_file

        raise FileExistsError(
            "A Bronze file with the same name already exists "
            "but has a different size. Investigate before replacing it."
        )

    # Copy original file without modifying its contents
    shutil.copy2(source_file, bronze_file)

    logger.info(
        "Successfully ingested file into Bronze: %s",
        bronze_file
    )

    return bronze_file
