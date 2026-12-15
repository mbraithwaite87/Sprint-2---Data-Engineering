import pytest

from src.download_bixi import extract_season


@pytest.mark.parametrize(
    "url, expected",
    [
        (
            "https://example.com/uploads/2023/06/Historique-BIXI-2021.zip",
            2021,
        ),
        (
            "https://example.com/uploads/2024/01/DonneesOuvertes2023_12.zip",
            2023,
        ),
        (
            "https://example.com/uploads/2025/01/DonneesOuvertes2024_0102.zip",
            2024,
        ),
        (
            "https://example.com/uploads/2026/11/DonneesOuvertes2026.zip",
            2026,
        ),
        (
            "https://example.com/uploads/2026/11/rides.zip",
            None,
        ),
    ],
)
def test_extract_season(url, expected):
    # Act
    actual = extract_season(url)

    # Assert
    assert actual == expected