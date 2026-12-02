import datetime

import pytest

from across_data_ingestion.util.across_server import sdk


@pytest.fixture
def expected_low_fi_planned_schedule(
    fake_telescope: sdk.Telescope, fake_instrument: sdk.Instrument
) -> sdk.ScheduleCreate:
    return sdk.ScheduleCreate.model_validate(
        {
            "telescope_id": fake_telescope.id,
            "name": "nustar_low_fidelity_planned_2025-09-11_2025-09-18",
            "date_range": {
                "begin": datetime.datetime(2025, 9, 11, 5, 30, 11),
                "end": datetime.datetime(2025, 9, 18, 4, 45),
            },
            "status": "planned",
            "external_id": None,
            "fidelity": "low",
            "observations": [
                {
                    "instrument_id": fake_instrument.id,
                    "object_name": "Abell_520",
                    "pointing_position": {"ra": 73.57913, "dec": 2.94689},
                    "date_range": {
                        "begin": datetime.datetime(2025, 9, 11, 5, 30, 11),
                        "end": datetime.datetime(2025, 9, 13, 15, 45),
                    },
                    "external_observation_id": "71001002005",
                    "type": "timing",
                    "status": "planned",
                    "pointing_angle": 0.0,
                    "exposure_time": 114900.0,
                    "reason": None,
                    "description": None,
                    "proposal_reference": None,
                    "object_position": None,
                    "depth": None,
                    "bandpass": sdk.Bandpass(
                        sdk.EnergyBandpass.model_validate(
                            {
                                "filter_name": "NuSTAR",
                                "min": 3.0,
                                "max": 78.4,
                                "type": "ENERGY",
                                "unit": "keV",
                            },
                        )
                    ),
                    "t_resolution": None,
                    "em_res_power": None,
                    "o_ucd": None,
                    "pol_states": None,
                    "pol_xel": None,
                    "category": None,
                    "priority": None,
                    "tracking_type": None,
                    "created_on": None,
                    "created_by_id": None,
                    "footprint": None,
                },
                {
                    "instrument_id": fake_instrument.id,
                    "object_name": "ESO353_G009",
                    "pointing_position": {"ra": 22.958799, "dec": -33.119701},
                    "date_range": {
                        "begin": datetime.datetime(2025, 9, 13, 16, 15, 9),
                        "end": datetime.datetime(2025, 9, 14, 3, 50),
                    },
                    "external_observation_id": "60061013002",
                    "type": "timing",
                    "status": "planned",
                    "pointing_angle": 0.0,
                    "exposure_time": 23800.0,
                    "reason": None,
                    "description": None,
                    "proposal_reference": None,
                    "object_position": None,
                    "depth": None,
                    "bandpass": sdk.Bandpass(
                        sdk.EnergyBandpass.model_validate(
                            {
                                "filter_name": "NuSTAR",
                                "min": 3.0,
                                "max": 78.4,
                                "type": "ENERGY",
                                "unit": "keV",
                            },
                        )
                    ),
                    "t_resolution": None,
                    "em_res_power": None,
                    "o_ucd": None,
                    "pol_states": None,
                    "pol_xel": None,
                    "category": None,
                    "priority": None,
                    "tracking_type": None,
                    "created_on": None,
                    "created_by_id": None,
                    "footprint": None,
                },
                {
                    "instrument_id": fake_instrument.id,
                    "object_name": "3XMM_J181923d7m17061",
                    "pointing_position": {"ra": 274.84904, "dec": -17.10439},
                    "date_range": {
                        "begin": datetime.datetime(2025, 9, 14, 4, 35, 5),
                        "end": datetime.datetime(2025, 9, 15, 10, 45),
                    },
                    "external_observation_id": "31101012004",
                    "type": "timing",
                    "status": "planned",
                    "pointing_angle": 0.0,
                    "exposure_time": 58900.0,
                    "reason": None,
                    "description": None,
                    "proposal_reference": None,
                    "object_position": None,
                    "depth": None,
                    "bandpass": sdk.Bandpass(
                        sdk.EnergyBandpass.model_validate(
                            {
                                "filter_name": "NuSTAR",
                                "min": 3.0,
                                "max": 78.4,
                                "type": "ENERGY",
                                "unit": "keV",
                            },
                        )
                    ),
                    "t_resolution": None,
                    "em_res_power": None,
                    "o_ucd": None,
                    "pol_states": None,
                    "pol_xel": None,
                    "category": None,
                    "priority": None,
                    "tracking_type": None,
                    "created_on": None,
                    "created_by_id": None,
                    "footprint": None,
                },
                {
                    "instrument_id": fake_instrument.id,
                    "object_name": "HD_45166",
                    "pointing_position": {"ra": 96.579833, "dec": 7.974461},
                    "date_range": {
                        "begin": datetime.datetime(2025, 9, 15, 11, 45, 11),
                        "end": datetime.datetime(2025, 9, 18, 4, 45),
                    },
                    "external_observation_id": "31101005002",
                    "type": "timing",
                    "status": "planned",
                    "pointing_angle": 0.0,
                    "exposure_time": 123500.0,
                    "reason": None,
                    "description": None,
                    "proposal_reference": None,
                    "object_position": None,
                    "depth": None,
                    "bandpass": sdk.Bandpass(
                        sdk.EnergyBandpass.model_validate(
                            {
                                "filter_name": "NuSTAR",
                                "min": 3.0,
                                "max": 78.4,
                                "type": "ENERGY",
                                "unit": "keV",
                            },
                        )
                    ),
                    "t_resolution": None,
                    "em_res_power": None,
                    "o_ucd": None,
                    "pol_states": None,
                    "pol_xel": None,
                    "category": None,
                    "priority": None,
                    "tracking_type": None,
                    "created_on": None,
                    "created_by_id": None,
                    "footprint": None,
                },
            ],
        }
    )
