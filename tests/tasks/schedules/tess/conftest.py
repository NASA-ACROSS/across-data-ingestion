import uuid
from collections.abc import Generator
from unittest.mock import MagicMock, patch

import pytest
import structlog

from across_data_ingestion.util.across_server import sdk

from .mocks.orbit_observations.ACROSS_schedule_output import (  # noqa: F401
    fake_tess_orbit_schedules,
)
from .mocks.placeholder_observations.ACROSS_schedule_output import (  # noqa: F401
    fake_tess_placeholder_schedules,
)


@pytest.fixture
def bandpass() -> sdk.Bandpass:
    return sdk.Bandpass(
        sdk.WavelengthBandpass(
            min=6000,
            max=10000,
            peak_wavelength=7865,
            unit=sdk.WavelengthUnit.ANGSTROM,
            filter_name="TESS_red",
        )
    )


## SET DATA FROM TOP-LEVEL FIXTURES ##
@pytest.fixture(autouse=True)
def set_telescope(
    mock_telescope_api: MagicMock,
    fake_tess_telescope: sdk.Telescope,
    mock_instrument_api: MagicMock,
    fake_tess_instrument: sdk.Instrument,
) -> None:
    mock_telescope_api.get_telescopes.return_value = [fake_tess_telescope]
    mock_instrument_api.get_instruments.return_value = [fake_tess_instrument]


## MOCK BEHAVIOR ##
@pytest.fixture
def mock_logger() -> Generator[MagicMock]:
    # must be patched because it is set at runtime when the file is imported.
    with patch(
        "across_data_ingestion.tasks.schedules.tess.low_fidelity_planned.logger",
        MagicMock(spec=structlog.stdlib.BoundLogger),
    ) as mock_logger:
        yield mock_logger


## FAKE DATA ##
@pytest.fixture
def fake_tess_telescope(fake_telescope: sdk.Telescope) -> sdk.Telescope:
    fake_telescope.id = uuid.uuid4()

    for i in fake_telescope.instruments or []:
        i.id = uuid.uuid4()
        i.footprints = []

    return fake_telescope


@pytest.fixture
def fake_tess_instrument(fake_instrument: sdk.Instrument) -> sdk.Instrument:
    if fake_instrument.telescope is None:
        fake_instrument.telescope = sdk.IDNameSchema(
            id=uuid.uuid4(), name="TESS Telescope", short_name="TESS"
        )

    fake_instrument.telescope.name = "TESS Telescope"
    fake_instrument.telescope.short_name = "TESS"
    fake_instrument.name = "TESS instrument"
    fake_instrument.short_name = "FAKE_INSTRUMENT"
    fake_instrument.footprints = []

    return fake_instrument


@pytest.fixture
def fake_create_many_schedules(
    fake_tess_telescope: sdk.Telescope,
    fake_tess_placeholder_schedules: list[sdk.ScheduleCreate],  # noqa: F811
    fake_tess_orbit_schedules: list[sdk.ScheduleCreate],  # noqa: F811
) -> dict[str, sdk.ScheduleCreateMany]:
    return {
        "placeholder_observations": sdk.ScheduleCreateMany(
            schedules=fake_tess_placeholder_schedules,
            telescope_id=fake_tess_telescope.id,
        ),
        "orbit_observations": sdk.ScheduleCreateMany(
            schedules=fake_tess_orbit_schedules,
            telescope_id=fake_tess_telescope.id,
        ),
    }
