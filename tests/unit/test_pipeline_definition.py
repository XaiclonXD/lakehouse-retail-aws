"""Structure of the Step Functions definition: every transition exists and `desde` starts where it says."""
import json
import pathlib

ASL = pathlib.Path(__file__).parents[2] / "orchestration/step-functions/definitions/lakehouse_pipeline.asl.json"
definition = json.loads(ASL.read_text(encoding="utf-8"))  # ${...} placeholders are plain text in JSON


def _transitions(states):
    for name, state in states.items():
        for key in ("Next", "Default"):
            if key in state:
                yield name, state[key], states
        for rule in state.get("Choices", []) + state.get("Catch", []):
            yield name, rule["Next"], states
        for branch in state.get("Branches", []):
            yield from _transitions(branch["States"])


def test_every_transition_goes_to_a_state_that_exists():
    missing = [(src, dst) for src, dst, states in _transitions(definition["States"]) if dst not in states]
    assert missing == []


def test_the_pipeline_goes_bronze_silver_gold_then_serving():
    states = definition["States"]
    assert states["ToBronze"]["Next"] == "ToSilver"
    assert states["ToSilver"]["Next"] == "ToGold"
    assert states["ToGold"]["Next"] == "LoadServing"
    assert states["LoadServing"]["Next"] == "RecordRunSucceeded"


def test_desde_starts_the_run_at_that_step_and_rejects_anything_else():
    choice = definition["States"]["ElegirInicio"]
    assert definition["States"]["RecordRunStarted"]["Next"] == "ElegirInicio"
    assert choice["Default"] == "Ingest"
    targets = {rule["Condition"].split("= '")[-1].split("'")[0]: rule["Next"]
               for rule in choice["Choices"] if "= '" in rule["Condition"]}
    assert targets == {"bronze": "ToBronze", "silver": "ToSilver", "gold": "ToGold", "serving": "LoadServing"}
    invalid = choice["Choices"][0]  # checked first, so a typo never falls through to the full ingest
    assert invalid["Next"] == "RecordRunFailed" and invalid["Assign"]["run_error"]["Error"] == "EntradaInvalida"


def test_to_bronze_gets_reprocesar_desde_only_when_the_input_has_it():
    args = definition["States"]["ToBronze"]["Arguments"]["Arguments"]
    assert "$exists($states.context.Execution.Input.reprocesar_desde)" in args
    assert "'--ingest_date'" in args
