from collections import defaultdict


def test_trial_parents_and_dates(dataset):
    seasons = {s.season_id: s for s in dataset.seasons}
    for trial in dataset.trials:
        assert trial.crop_id in {c.crop_id for c in dataset.crops}
        assert trial.location_id in {loc.location_id for loc in dataset.locations}
        season = seasons[trial.season_id]
        assert (
            season.start_date
            <= trial.planting_date
            < trial.harvest_date
            <= season.end_date
        )


def test_randomized_replications(dataset, config):
    trials = {t.trial_id: t for t in dataset.trials}
    crops = {g.genotype_id: g.crop_id for g in dataset.genotypes}
    entries = defaultdict(list)
    numbers = defaultdict(list)
    for p in dataset.plots:
        assert crops[p.genotype_id] == trials[p.trial_id].crop_id
        assert 1 <= p.replication <= config.replications
        entries[p.trial_id, p.replication].append(p.genotype_id)
        numbers[p.trial_id].append(p.plot_number)
    for trial in trials:
        selected = set(entries[trial, 1])
        assert len(selected) == config.genotypes_per_trial
        for rep in range(1, config.replications + 1):
            assert sorted(entries[trial, rep]) == sorted(selected)
        count = config.replications * config.genotypes_per_trial
        assert sorted(numbers[trial]) == list(range(1, count + 1))
