import uuid
from datetime import datetime
from unittest.mock import MagicMock

import httpx
import pandas as pd
import pytest
import structlog

import across_data_ingestion.tasks.schedules.xmm_newton.low_fidelity_planned as task
from across_data_ingestion.util.across_server import sdk

from .mocks.low_fidelity_planned_mock_schedule_output import (  # noqa: F401
    xmm_newton_planned_schedule,
)


@pytest.fixture
def mock_logger(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    # must be patched because it is set at runtime when the file is imported.
    mock = MagicMock(spec=structlog.stdlib.BoundLogger)
    monkeypatch.setattr(task, "logger", mock)
    return mock


@pytest.fixture(autouse=True)
def set_sdk_data(
    mock_telescope_api: MagicMock,
    fake_telescope: sdk.Telescope,
) -> None:
    mock_telescope_api.get_telescopes.return_value = [fake_telescope]


@pytest.fixture
def fake_instrument_id() -> uuid.UUID:
    return uuid.uuid4()


@pytest.fixture
def fake_mos_instrument() -> sdk.TelescopeInstrument:
    return sdk.TelescopeInstrument(
        id=uuid.uuid4(),
        name="European Photon Imaging Camera - MOS",
        short_name="EPIC-MOS",
        created_on=datetime.now(),
        filters=[],
        is_observation_request_enabled=False,
    )


@pytest.fixture
def fake_pn_instrument() -> sdk.TelescopeInstrument:
    return sdk.TelescopeInstrument(
        id=uuid.uuid4(),
        name="European Photon Imaging Camera - pn",
        short_name="EPIC-PN",
        created_on=datetime.now(),
        filters=[],
        is_observation_request_enabled=False,
    )


@pytest.fixture
def fake_rgs_instrument() -> sdk.TelescopeInstrument:
    return sdk.TelescopeInstrument(
        id=uuid.uuid4(),
        name="Reflection Grating Spectrometer",
        short_name="RGS",
        created_on=datetime.now(),
        filters=[],
        is_observation_request_enabled=False,
    )


@pytest.fixture
def fake_om_instrument() -> sdk.TelescopeInstrument:
    return sdk.TelescopeInstrument(
        id=uuid.uuid4(),
        name="Optical Monitor",
        short_name="OM",
        created_on=datetime.now(),
        filters=[],
        is_observation_request_enabled=False,
    )


@pytest.fixture
def fake_telescope(
    fake_mos_instrument: sdk.TelescopeInstrument,
    fake_pn_instrument: sdk.TelescopeInstrument,
    fake_rgs_instrument: sdk.TelescopeInstrument,
    fake_om_instrument: sdk.TelescopeInstrument,
) -> sdk.Telescope:
    return sdk.Telescope(
        id=uuid.uuid4(),
        name="X-ray Multi-Mirror Mission",
        short_name="XMM-Newton",
        created_on=datetime.now(),
        instruments=[
            fake_mos_instrument,
            fake_pn_instrument,
            fake_rgs_instrument,
            fake_om_instrument,
        ],
    )


@pytest.fixture
def fake_instrument(
    fake_instrument_id: uuid.UUID,
    fake_telescope: sdk.Telescope,
    fake_filters: list[sdk.Filter],
) -> sdk.Instrument:
    return sdk.Instrument(
        id=fake_instrument_id,
        name="FAKE XMM INSTRUMENT",
        short_name="XMM_FAKE",
        created_on=datetime.now(),
        filters=fake_filters,
        telescope=sdk.IDNameSchema(
            id=fake_telescope.id,
            name=fake_telescope.name,
            short_name=fake_telescope.short_name,
        ),
        is_observation_request_enabled=False,
    )


@pytest.fixture
def fake_filters(fake_instrument_id: uuid.UUID) -> list[sdk.Filter]:
    filters = [
        {
            "id": uuid.uuid4(),
            "name": "FAKE XMM FILTER",
            "short_name": "XMM FAKE ABCD",
            "min_wavelength": 2000.0,
            "max_wavelength": 4000.0,
            "instrument_id": fake_instrument_id,
            "created_on": datetime.now(),
            "peak_wavelength": None,
            "reference_url": None,
            "sensitivity_depth": None,
            "sensitivity_depth_unit": None,
            "sensitivity_time_seconds": None,
            "is_operational": True,
        },
        {
            "id": uuid.uuid4(),
            "name": "FAKE HST FILTER 2",
            "short_name": "HST FAKE WXYZ",
            "min_wavelength": 3500.0,
            "max_wavelength": 5500.0,
            "instrument_id": fake_instrument_id,
            "created_on": datetime.now(),
            "peak_wavelength": None,
            "reference_url": None,
            "sensitivity_depth": None,
            "sensitivity_depth_unit": None,
            "sensitivity_time_seconds": None,
            "is_operational": True,
        },
    ]
    return [sdk.Filter.model_validate(f) for f in filters]


@pytest.fixture
def mock_planned_schedule_table() -> pd.DataFrame:
    return pd.read_csv(
        "tests/tasks/schedules/xmm_newton/mocks/planned_schedule_table.csv"
    )


@pytest.fixture(autouse=True)
def mock_read_planned_schedule_table(
    monkeypatch: pytest.MonkeyPatch,
    mock_planned_schedule_table: pd.DataFrame,
) -> MagicMock:
    mock = MagicMock(return_value=mock_planned_schedule_table)
    monkeypatch.setattr(task, "read_planned_schedule_table", mock)
    return mock


@pytest.fixture(autouse=True)
def mock_httpx_post(
    monkeypatch: pytest.MonkeyPatch,
    fake_httpx_response: MagicMock,
) -> MagicMock:
    fake_httpx_response.status_code = 200
    fake_httpx_response.text = "some text"
    mock = MagicMock(return_value=fake_httpx_response)
    monkeypatch.setattr(httpx, "post", mock)
    return mock


@pytest.fixture(autouse=True)
def fake_datetime() -> MagicMock:
    fake_datetime = datetime(2025, 1, 1)
    return MagicMock(return_value=fake_datetime)


@pytest.fixture(autouse=True)
def mock_get_datetime_now(
    monkeypatch: pytest.MonkeyPatch, fake_datetime: MagicMock
) -> MagicMock:
    """Mock get_datetime_now() for reproducible test results"""
    monkeypatch.setattr(task, "get_datetime_now", fake_datetime)
    return fake_datetime
