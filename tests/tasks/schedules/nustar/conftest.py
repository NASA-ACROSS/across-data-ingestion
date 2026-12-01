import os
from collections.abc import Generator
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import structlog
from astropy.io import ascii  # type: ignore[import-untyped]
from astropy.table import Table  # type: ignore[import-untyped]
from astroquery.heasarc import Heasarc  # type: ignore[import-untyped]

from across_data_ingestion.util.across_server import sdk

from .mocks.low_fidelity_planned_schedule import (  # noqa: F401
    expected_low_fi_planned_schedule,
)


## SET DATA FROM TOP-LEVEL FIXTURES ##
@pytest.fixture(autouse=True)
def set_telescope(
    mock_telescope_api: MagicMock,
    fake_nustar_telescope: sdk.Telescope,
    mock_instrument_api: MagicMock,
    fake_nustar_instrument: sdk.Instrument,
) -> None:
    mock_telescope_api.get_telescopes.return_value = [fake_nustar_telescope]
    mock_instrument_api.get_instruments.return_value = [fake_nustar_instrument]


MOCK_FILE_BASE_PATH = os.path.join(os.path.dirname(__file__), "mocks/")
MOCK_OBSERVATION_TABLE_NAME = "NUMASTER_mock_table.ascii"
MOCK_PLANNED_SCHEDULE_TABLE_NAME = "nustar_mock_planned_schedule_table.csv"
MOCK_SCHEDULE_OUTPUT_JSON = "nustar_as_flown_mock_schedule_output.json"


## MOCK BEHAVIOR ##
@pytest.fixture
def mock_logger() -> Generator[MagicMock]:
    # must be patched because it is set at runtime when the file is imported.
    with patch(
        "across_data_ingestion.tasks.schedules.nustar.as_flown.logger",
        MagicMock(spec=structlog.stdlib.BoundLogger),
    ) as mock_logger:
        yield mock_logger


@pytest.fixture
def mock_planned_logger() -> Generator[MagicMock]:
    # must be patched because it is set at runtime when the file is imported.
    with patch(
        "across_data_ingestion.tasks.schedules.nustar.low_fidelity_planned.logger",
        MagicMock(spec=structlog.stdlib.BoundLogger),
    ) as mock_logger:
        yield mock_logger


@pytest.fixture(autouse=True)
def mock_heasarc_query_tap(
    monkeypatch: pytest.MonkeyPatch, fake_observation_table: Table
) -> Generator[MagicMock]:
    mock_res = MagicMock()
    mock_res.to_table = MagicMock(return_value=fake_observation_table)

    mock_heasarc_query_tap = MagicMock(return_value=mock_res)

    monkeypatch.setattr(Heasarc, "query_tap", mock_heasarc_query_tap)

    return mock_heasarc_query_tap


@pytest.fixture(autouse=True)
def mock_pandas_read_html(
    monkeypatch: pytest.MonkeyPatch, fake_planned_schedule_dataframe: pd.DataFrame
) -> MagicMock:
    mock_read_html = MagicMock(return_value=[fake_planned_schedule_dataframe])
    monkeypatch.setattr(pd, "read_html", mock_read_html)
    return mock_read_html


## FAKE DATA ##
@pytest.fixture
def fake_observation_table() -> Table:
    return Table(ascii.read(MOCK_FILE_BASE_PATH + MOCK_OBSERVATION_TABLE_NAME))


@pytest.fixture
def fake_planned_schedule_dataframe() -> pd.DataFrame:
    return pd.read_csv(MOCK_FILE_BASE_PATH + MOCK_PLANNED_SCHEDULE_TABLE_NAME)


@pytest.fixture
def fake_nustar_telescope(fake_telescope: sdk.Telescope) -> sdk.Telescope:
    fake_telescope.name = "NUSTAR Telescope"
    fake_telescope.short_name = "NUSTAR"

    return fake_telescope


@pytest.fixture
def fake_nustar_instrument(
    fake_instrument: sdk.Instrument, fake_telescope: sdk.Telescope
) -> sdk.Instrument:
    fake_instrument.name = "nustar instrument"
    fake_instrument.short_name = "FAKE_INSTRUMENT"
    fake_instrument.footprints = []
    fake_instrument.telescope = sdk.IDNameSchema(
        id=fake_telescope.id,
        name=fake_telescope.name,
        short_name=fake_telescope.short_name,
    )

    return fake_instrument
