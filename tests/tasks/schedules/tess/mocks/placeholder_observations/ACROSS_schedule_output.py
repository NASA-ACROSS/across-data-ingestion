from datetime import datetime

import pytest

from across_data_ingestion.util.across_server import sdk


@pytest.fixture
def fake_tess_placeholder_schedules(
    fake_telescope: sdk.Telescope,
    fake_instrument: sdk.Instrument,
    bandpass: sdk.Bandpass,
) -> list[sdk.ScheduleCreate]:
    schedules = [
        {
            "name": "TESS_sector_87",
            "telescope_id": fake_telescope.id,
            "status": sdk.ScheduleStatus.PLANNED,
            "fidelity": sdk.ScheduleFidelity.LOW,
            "date_range": sdk.DateRange(
                begin=datetime.fromisoformat("2024-12-18 00:00:00"),
                end=datetime.fromisoformat("2025-01-14 00:00:00"),
            ),
            "observations": [
                {
                    "instrument_id": fake_instrument.id,
                    "object_name": "TESS_sector_87_placeholder",
                    "external_observation_id": "TESS_sector_87_placeholder",
                    "pointing_position": sdk.Coordinate(ra=97.9629, dec=-32.3927),
                    "pointing_angle": 175.9167,
                    "date_range": sdk.DateRange(
                        begin=datetime.fromisoformat("2024-12-18 00:00:00"),
                        end=datetime.fromisoformat("2025-01-14 00:00:00"),
                    ),
                    "exposure_time": 2332800,
                    "status": sdk.ObservationStatus.PLANNED,
                    "type": sdk.ObservationType.IMAGING,
                    "bandpass": bandpass,
                    "footprint": None,
                }
            ],
        },
        {
            "name": "TESS_sector_88",
            "telescope_id": fake_telescope.id,
            "status": sdk.ScheduleStatus.PLANNED,
            "fidelity": sdk.ScheduleFidelity.LOW,
            "date_range": sdk.DateRange(
                begin=datetime.fromisoformat("2025-01-14 00:00:00"),
                end=datetime.fromisoformat("2025-02-11 00:00:00"),
            ),
            "observations": [
                {
                    "instrument_id": fake_instrument.id,
                    "object_name": "TESS_sector_88_placeholder",
                    "external_observation_id": "TESS_sector_88_placeholder",
                    "pointing_position": sdk.Coordinate(ra=116.8315, dec=-35.7542),
                    "pointing_angle": 163.0201,
                    "date_range": sdk.DateRange(
                        begin=datetime.fromisoformat("2025-01-14 00:00:00"),
                        end=datetime.fromisoformat("2025-02-11 00:00:00"),
                    ),
                    "exposure_time": 2419200,
                    "status": sdk.ObservationStatus.PLANNED,
                    "type": sdk.ObservationType.IMAGING,
                    "bandpass": bandpass,
                    "footprint": None,
                }
            ],
        },
    ]

    return [sdk.ScheduleCreate.model_validate(schedule) for schedule in schedules]
