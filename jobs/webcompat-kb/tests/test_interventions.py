from webcompat_kb.etl.interventions import InterventionData, UAStringStruct


def test_ua_string_params() -> None:
    data = InterventionData.model_validate(
        {
            "platforms": ["android"],
            "ua_string": [
                "add_Chrome",
                {"change": "add_Firefox_as_Gecko", "version": "120"},
                {"change": "replace", "what": "Firefox", "with": "FxQuantum"},
            ],
        }
    )
    assert UAStringStruct.from_model(data.ua_string) == [
        UAStringStruct("add_Chrome", None),
        UAStringStruct("add_Firefox_as_Gecko", {"version": "120"}),
        UAStringStruct("replace", {"what": "Firefox", "with": "FxQuantum"}),
    ]
