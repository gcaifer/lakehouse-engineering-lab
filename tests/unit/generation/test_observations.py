from collections import Counter
from decimal import Decimal


def test_measurement_contract(dataset):
    bounds = {
        "CRP001": [(2000, 5500), (10, 20), (60, 140), (30, 75)],
        "CRP002": [(4000, 14000), (12, 30), (150, 350), (45, 90)],
    }
    trials = {t.trial_id: t for t in dataset.trials}
    plots = {p.plot_id: trials[p.trial_id] for p in dataset.plots}
    assert {t.crop_id for t in trials.values()} == bounds.keys()
    counts = Counter((o.plot_id, o.trait_id) for o in dataset.observations)
    assert counts == {(plot, t.trait_id): 1 for plot in plots for t in dataset.traits}
    for o in dataset.observations:
        trial = plots[o.plot_id]
        value = o.observed_value
        assert isinstance(value, Decimal) and value.as_tuple().exponent == -2
        low, high = bounds[trial.crop_id][int(o.trait_id[-1]) - 1]
        assert low <= value <= high
        assert trial.planting_date <= o.observation_date <= trial.harvest_date
        if o.trait_id in ("TRT001", "TRT002"):
            assert o.observation_date == trial.harvest_date
        elif o.trait_id == "TRT004":
            assert value == (o.observation_date - trial.planting_date).days
