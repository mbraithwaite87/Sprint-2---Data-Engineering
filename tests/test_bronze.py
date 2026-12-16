from unittest.mock import MagicMock, patch

import pytest

from src.bronze import register_file
from src.schema_registry import SchemaDriftError


def test_unknown_schema_rejected_on_every_registration(tmp_path):

    # Arrange: Create an unsupported CSV file
    path = tmp_path / "unknown_schema.csv"

    path.write_text(
        "ride_start,ride_end,station_id\n"
        "2024-06-15 10:00:00,2024-06-15 10:10:00,100\n",
        encoding="utf-8"
    )

    mock_collection = MagicMock()
    mock_collection.find_one.return_value = None

    with patch(
        "src.bronze.bronze_db",
        return_value={"file_manifest": mock_collection}
    ):

        # Act and Assert: First registration
        with pytest.raises(SchemaDriftError):
            register_file(path, kind="rides")

        mock_collection.insert_one.assert_called_once()

        # Simulate the persisted manifest
        stored_manifest = (
            mock_collection.insert_one.call_args.args[0]
        )

        mock_collection.find_one.return_value = (
            stored_manifest.copy()
        )

        # Assert: Manifest state
        assert stored_manifest["schema_era"] == "UNKNOWN"
        assert stored_manifest["processed"] is False

        # Act and Assert: Repeated registration
        with pytest.raises(SchemaDriftError):
            register_file(path, kind="rides")

        # Assert: No duplicate registration
        mock_collection.insert_one.assert_called_once()
        
@pytest.mark.parametrize("processed", [False, True])
def test_known_schema_registration_is_idempotent(
    tmp_path, processed
):
    # Arrange: Create a recognized Era B CSV
    path = tmp_path / "known_schema.csv"

    path.write_text(
        "start_date,emplacement_pk_start,"
        "end_date,emplacement_pk_end,"
        "duration_sec,is_member\n"
        "2021-06-15 10:00:00,100,"
        "2021-06-15 10:10:00,200,600,1\n",
        encoding="utf-8"
    )

    mock_collection = MagicMock()
    mock_collection.find_one.return_value = None

    with patch(
        "src.bronze.bronze_db",
        return_value={"file_manifest": mock_collection}
    ):

        # Act: Register the recognized file
        first_manifest = register_file(
            path, kind="rides"
        )

        # Assert: Initial registration
        assert first_manifest["schema_era"] == "era_b"
        assert first_manifest["processed"] is False

        mock_collection.insert_one.assert_called_once()

        # Simulate the persisted processing state
        stored_manifest = first_manifest.copy()
        stored_manifest["processed"] = processed

        mock_collection.find_one.return_value = (
            stored_manifest.copy()
        )

        # Act: Register the same file again
        repeated_manifest = register_file(
            path, kind="rides"
        )

        # Assert: Manifest remains unchanged
        assert repeated_manifest == stored_manifest
        assert repeated_manifest["processed"] is processed

        # Assert: No duplicate insertion or update
        mock_collection.insert_one.assert_called_once()
        mock_collection.update_one.assert_not_called()