from math import isclose, isfinite
from pathlib import Path

import yaml


def load(path="config/simulation.yaml"):
    config = yaml.safe_load(Path(path).read_text())
    weights = config["scenarios"]
    expected = {"normal", "delayed_settlement", "missing_settlement", "amount_mismatch",
                "duplicate", "missing_ledger", "invalid"}
    if (weights.keys() != expected or any(w < 0 for w in weights.values())
            or not isclose(sum(weights.values()), 100)):
        raise ValueError("All seven scenario percentages must be nonnegative and total 100")
    hours = config["hourly_multipliers"]
    if 0 not in hours or any(type(h) != int or not 0 <= h <= 23 for h in hours):
        raise ValueError("Specify hours from 0 to 23, starting at midnight")
    if any(not isfinite(v) or v <= 0 for v in [config["transactions_per_second"], *hours.values()]):
        raise ValueError("Rates and multipliers must be positive")
    if not 0 <= config["failure_percent"] <= 100:
        raise ValueError("Invalid failure percentage")
    for key in ("bank", "ledger", "delayed_bank"):
        low, high = config["delays"][key]
        if type(low) != int or type(high) != int or not 0 <= low <= high:
            raise ValueError(f"Invalid delay range for {key}")
    return config


def rate(config, hour):
    hours = config["hourly_multipliers"]
    return config["transactions_per_second"] * hours[max(h for h in hours if h <= hour)]
