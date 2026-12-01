import uuid
from collections.abc import Generator
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest
import structlog

from across_data_ingestion.util.across_server import sdk

from .mocks.fake_across_jwst_plan import fake_across_plan  # noqa: F401
from .mocks.fake_jwst_plan import fake_jwst_plan  # noqa: F401


## SET DATA FROM TOP-LEVEL FIXTURES ##
@pytest.fixture(autouse=True)
def set_telescope(
    mock_telescope_api: MagicMock,
    fake_jwst_telescope: sdk.Telescope,
) -> None:
    mock_telescope_api.get_telescopes.return_value = [fake_jwst_telescope]


## MOCK BEHAVIOR ##
@pytest.fixture
def mock_logger() -> Generator[MagicMock]:
    # must be patched because it is set at runtime when the file is imported.
    with patch(
        "across_data_ingestion.tasks.schedules.jwst.low_fidelity_planned.logger",
        MagicMock(spec=structlog.stdlib.BoundLogger),
    ) as mock_logger:
        yield mock_logger


## FAKE DATA ##
@pytest.fixture
def fake_jwst_telescope(
    fake_telescope: sdk.Telescope, fake_jwst_instruments: list[sdk.TelescopeInstrument]
) -> sdk.Telescope:
    fake_telescope.instruments = fake_jwst_instruments

    return fake_telescope


@pytest.fixture
def fake_jwst_instrument_nircam() -> sdk.TelescopeInstrument:
    return sdk.TelescopeInstrument(
        id=uuid.uuid4(),
        name="NIRCAM",
        short_name="JWST_NIRCAM",
        created_on=datetime.now(),
        footprints=[],
        is_observation_request_enabled=False,
    )


@pytest.fixture
def fake_jwst_instrument_nirspec() -> sdk.TelescopeInstrument:
    return sdk.TelescopeInstrument(
        id=uuid.uuid4(),
        name="NIRSPEC",
        short_name="JWST_NIRSPEC",
        created_on=datetime.now(),
        footprints=[],
        is_observation_request_enabled=False,
    )


@pytest.fixture
def fake_jwst_instrument_miri() -> sdk.TelescopeInstrument:
    return sdk.TelescopeInstrument(
        id=uuid.uuid4(),
        name="MIRI",
        short_name="JWST_MIRI",
        created_on=datetime.now(),
        footprints=[],
        is_observation_request_enabled=False,
    )


@pytest.fixture
def fake_jwst_instrument_niriss() -> sdk.TelescopeInstrument:
    return sdk.TelescopeInstrument(
        id=uuid.uuid4(),
        name="NIRISS",
        short_name="JWST_NIRISS",
        created_on=datetime.now(),
        footprints=[],
        is_observation_request_enabled=False,
    )


@pytest.fixture
def fake_jwst_instruments(
    fake_jwst_instrument_miri: sdk.TelescopeInstrument,
    fake_jwst_instrument_nircam: sdk.TelescopeInstrument,
    fake_jwst_instrument_niriss: sdk.TelescopeInstrument,
    fake_jwst_instrument_nirspec: sdk.TelescopeInstrument,
) -> list[sdk.TelescopeInstrument]:
    return [
        fake_jwst_instrument_miri,
        fake_jwst_instrument_nircam,
        fake_jwst_instrument_niriss,
        fake_jwst_instrument_nirspec,
    ]
