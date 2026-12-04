import uuid
from collections.abc import Generator
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from astropy.table import Table  # type: ignore[import-untyped]

from across_data_ingestion.util.across_server import sdk


@pytest.fixture
def mock_planned_logger() -> Generator[MagicMock]:
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.high_fidelity_planned.logger"
    ) as mock_logger:
        yield mock_logger


@pytest.fixture
def mock_as_flown_logger() -> Generator[MagicMock]:
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.as_flown.logger"
    ) as mock_logger:
        yield mock_logger


@pytest.fixture
def mock_dynamic_too_logger() -> Generator[MagicMock]:
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.dynamic_too.logger"
    ) as mock_logger:
        yield mock_logger


@pytest.fixture
def fake_telescope(
    fake_telescope: sdk.Telescope, fake_instrument: sdk.Instrument
) -> sdk.Telescope:
    return sdk.Telescope(
        id=fake_telescope.id,
        name="Chandra",
        short_name="chandra",
        created_on=datetime.now(),
        instruments=[
            sdk.TelescopeInstrument(
                id=fake_instrument.id,
                name="CHANDRA ACIS",
                short_name="ACIS",
                created_on=datetime.now(),
                footprints=[],
                is_observation_request_enabled=False,
            )
        ],
    )


@pytest.fixture(autouse=True)
def set_sdk_data(mock_telescope_api: MagicMock, fake_telescope: sdk.Telescope) -> None:
    mock_telescope_api.get_telescopes.return_value = [fake_telescope]


@pytest.fixture
def fake_planned_observation_data() -> dict:
    return {
        "obsid": 28845,
        "start_date": "2025-06-30T22:23:23",
        "ra": "39.96041666666667",
        "dec": "-1.5856000000000001",
        "instrument": "ACIS-I",
        "grating": "NONE",
        "exposure_mode": "NONE",
    }


@pytest.fixture
def fake_planned_observation_table(
    fake_planned_observation_data: dict,
    request: pytest.FixtureRequest,
) -> Table:
    param = getattr(request, "param", "default")

    if param is None:
        return None
    elif param == "default":
        return Table([fake_planned_observation_data])
    else:
        return Table([fake_planned_observation_data])


@pytest.fixture
def fake_observed_observation_data() -> dict:
    return {
        "obsid": 28845,
        "target_name": "test target",
        "start_date": "2025-06-30T22:23:23",
        "ra": "39.96041666666667",
        "dec": "-1.5856000000000001",
        "instrument": "ACIS-I",
        "grating": "NONE",
        "exposure_mode": "NONE",
        "exposure_time": 3600,
        "proposal_number": "12345",
    }


@pytest.fixture
def fake_observed_observation_table(
    fake_observed_observation_data: dict,
    request: pytest.FixtureRequest,
) -> Table:
    param = getattr(request, "param", "default")

    if param is None:
        return None
    elif param == "default":
        return Table([fake_observed_observation_data])
    else:
        return Table([fake_observed_observation_data])


@pytest.fixture
def fake_exposure_times_data() -> dict:
    return {
        "obs_id": "28845",
        "target_name": "Abell 370",
        "t_plan_exptime": 20000.0,
    }


@pytest.fixture
def fake_exposure_times_table(
    fake_exposure_times_data: dict,
    request: pytest.FixtureRequest,
) -> Table:
    param = getattr(request, "param", "default")

    if param is None:
        return None
    elif param == "default":
        return Table([fake_exposure_times_data])
    else:
        return Table([fake_exposure_times_data])


@pytest.fixture
def mock_vo_service_planned_query(
    fake_planned_observation_table: Table, fake_exposure_times_table: Table
) -> AsyncMock:
    mock = AsyncMock()
    # ingest process queries for observations, then exposure times
    mock.side_effect = [fake_planned_observation_table, fake_exposure_times_table]

    return mock


@pytest.fixture
def mock_vo_service_planned(mock_vo_service_planned_query: AsyncMock) -> AsyncMock:
    mock_instance = AsyncMock()
    mock_instance.query = mock_vo_service_planned_query
    # mock the context management so it actually returns the expected instance
    mock_instance.__aenter__.return_value = mock_instance

    return mock_instance


@pytest.fixture(autouse=True)
def mock_vo_service_planned_cls(
    mock_vo_service_planned: AsyncMock,
) -> Generator[AsyncMock]:
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.high_fidelity_planned.VOService",
        return_value=mock_vo_service_planned,
    ) as mock_vo_service_cls:
        yield mock_vo_service_cls


@pytest.fixture
def mock_vo_service_observed_query(
    fake_observed_observation_table: Table,
) -> AsyncMock:
    mock = AsyncMock()
    mock.side_effect = [fake_observed_observation_table]

    return mock


@pytest.fixture
def mock_vo_service_observed(mock_vo_service_observed_query: AsyncMock) -> AsyncMock:
    mock_instance = AsyncMock()
    mock_instance.query = mock_vo_service_observed_query
    # mock the context management so it actually returns the expected instance
    mock_instance.__aenter__.return_value = mock_instance

    return mock_instance


@pytest.fixture(autouse=True)
def mock_vo_service_observed_cls(
    mock_vo_service_observed: AsyncMock,
) -> Generator[AsyncMock]:
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.as_flown.VOService",
        return_value=mock_vo_service_observed,
    ) as mock_vo_service_cls:
        yield mock_vo_service_cls


@pytest.fixture
def fake_instruments() -> list[sdk.TelescopeInstrument]:
    instruments = [
        {
            "name": "Instrument Name - ACIS",
            "short_name": "ACIS",
            "id": uuid.uuid4(),
            "created_on": "2025-10-09 00:00:00",
            "is_observation_request_enabled": True,
        },
        {
            "name": "Instrument Name - ACIS-HETG",
            "short_name": "ACIS-HETG",
            "id": uuid.uuid4(),
            "created_on": "2025-10-09 00:00:00",
            "is_observation_request_enabled": True,
        },
        {
            "name": "Instrument Name - ACIS-LETG",
            "short_name": "ACIS-LETG",
            "id": uuid.uuid4(),
            "created_on": "2025-10-09 00:00:00",
            "is_observation_request_enabled": True,
        },
        {
            "name": "Instrument Name - ACIS-CC",
            "short_name": "ACIS-CC",
            "id": uuid.uuid4(),
            "created_on": "2025-10-09 00:00:00",
            "is_observation_request_enabled": True,
        },
        {
            "name": "Instrument Name - HRC",
            "short_name": "HRC",
            "id": uuid.uuid4(),
            "created_on": "2025-10-09 00:00:00",
            "is_observation_request_enabled": True,
        },
        {
            "name": "Instrument Name - HRC-HETG",
            "short_name": "HRC-HETG",
            "id": uuid.uuid4(),
            "created_on": "2025-10-09 00:00:00",
            "is_observation_request_enabled": True,
        },
        {
            "name": "Instrument Name - HRC-LETG",
            "short_name": "HRC-LETG",
            "id": uuid.uuid4(),
            "created_on": "2025-10-09 00:00:00",
            "is_observation_request_enabled": True,
        },
        {
            "name": "Instrument Name - HRC-Timing",
            "short_name": "HRC-Timing",
            "id": uuid.uuid4(),
            "created_on": "2025-10-09 00:00:00",
            "is_observation_request_enabled": True,
        },
    ]

    return [sdk.TelescopeInstrument.model_validate(info) for info in instruments]


@pytest.fixture
def fake_instruments_by_short_name(
    fake_instruments: list[sdk.TelescopeInstrument],
) -> dict[str, sdk.TelescopeInstrument]:
    return {
        (instrument.short_name or ""): instrument for instrument in fake_instruments
    }


@pytest.fixture
def fake_potential_too_table() -> str:
    with open(
        "tests/tasks/schedules/chandra/mocks/chandra_dynamic_too_potential_too_schedule.html",
        "r",
    ) as f:
        return f.read()


@pytest.fixture
def fake_preliminary_too_table() -> str:
    with open(
        "tests/tasks/schedules/chandra/mocks/chandra_dynamic_too_preliminary_schedule.html",
        "r",
    ) as f:
        return f.read()


@pytest.fixture
def fake_final_too_table() -> str:
    with open(
        "tests/tasks/schedules/chandra/mocks/chandra_dynamic_too_final_schedule.html",
        "r",
    ) as f:
        return f.read()


@pytest.fixture
def fake_bad_too_table() -> str:
    with open(
        "tests/tasks/schedules/chandra/mocks/chandra_dynamic_too_bad_schedule.html",
        "r",
    ) as f:
        return f.read()


@pytest.fixture
def mock_read_chandra_too_page_potential_too(
    fake_potential_too_table: str,
) -> Generator[AsyncMock]:
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.dynamic_too.read_chandra_too_schedule_page",
        return_value=fake_potential_too_table,
    ) as mock:
        yield mock


@pytest.fixture
def mock_read_chandra_too_page_preliminary(
    fake_preliminary_too_table: str,
) -> Generator[AsyncMock]:
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.dynamic_too.read_chandra_too_schedule_page",
        return_value=fake_preliminary_too_table,
    ) as mock:
        yield mock


@pytest.fixture
def mock_read_chandra_too_page_final(
    fake_final_too_table: str,
) -> Generator[AsyncMock]:
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.dynamic_too.read_chandra_too_schedule_page",
        return_value=fake_final_too_table,
    ) as mock:
        yield mock


@pytest.fixture
def mock_read_chandra_too_page_bad(
    fake_bad_too_table: str,
) -> Generator[AsyncMock]:
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.dynamic_too.read_chandra_too_schedule_page",
        return_value=fake_bad_too_table,
    ) as mock:
        yield mock


@pytest.fixture
def mock_read_chandra_too_page_no_heading(
    fake_bad_too_table: str,
) -> Generator[AsyncMock]:
    fake_bad_too_table = fake_bad_too_table.replace("h3", "h4")
    with patch(
        "across_data_ingestion.tasks.schedules.chandra.dynamic_too.read_chandra_too_schedule_page",
        return_value=fake_bad_too_table,
    ) as mock:
        yield mock
