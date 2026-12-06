"""Train the LightGBM ranker on the Spark train Parquet, evaluate on the Spark dev Parquet.

Reuses the existing ranker code (load_training_data / train_ranker / evaluate_ranker /
save_model). MIND dev is later in time than train, so this is a time-based split, unlike
``pipelines.train_ranker`` which holds out a random 20% of groups.
"""

import argparse
import json
import logging
import time
from pathlib import Path

import numpy as np
import pandas as pd

from app.ranking.lightgbm_ranker import (
    FEATURE_COLUMNS,
    evaluate_ranker,
    load_training_data,
    save_model,
    train_ranker,
)

logger = logging.getLogger("train_eval_pit")


class _ColumnScorer:
    """Scores candidates by one feature column (popularity baseline)."""

    def __init__(self, column: str) -> None:
        self.column = column

    def predict(self, features: pd.DataFrame, /) -> np.ndarray:
        return features[self.column].to_numpy(dtype=float)


class _RandomScorer:
    def __init__(self, seed: int) -> None:
        self.rng = np.random.default_rng(seed)

    def predict(self, features: pd.DataFrame, /) -> np.ndarray:
        return self.rng.random(len(features))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--train-path", type=Path, required=True)
    parser.add_argument("--dev-path", type=Path, required=True)
    parser.add_argument("--model-path", type=Path, required=True)
    parser.add_argument("--metrics-path", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.model_path.exists():
        raise SystemExit(f"{args.model_path} already exists; refusing to overwrite")

    train = load_training_data(args.train_path)
    dev = load_training_data(args.dev_path)
    logger.info(
        "train: %d rows / %d groups; dev: %d rows / %d groups",
        len(train),
        train["group_id"].nunique(),
        len(dev),
        dev["group_id"].nunique(),
    )

    start = time.perf_counter()
    model = train_ranker(train)
    train_seconds = time.perf_counter() - start
    save_model(model, args.model_path)

    importance = [int(v) for v in model.booster_.feature_importance("gain")]
    results = {
        "ranker": evaluate_ranker(model, dev),
        "random_baseline": evaluate_ranker(_RandomScorer(42), dev),
        "popularity_baseline": evaluate_ranker(_ColumnScorer("article_popularity"), dev),
        "train_rows": len(train),
        "dev_rows": len(dev),
        "train_groups": int(train["group_id"].nunique()),
        "dev_groups": int(dev["group_id"].nunique()),
        "train_fit_seconds": round(train_seconds, 1),
        "feature_importance": dict(zip(FEATURE_COLUMNS, importance, strict=True)),
    }
    args.metrics_path.parent.mkdir(parents=True, exist_ok=True)
    args.metrics_path.write_text(json.dumps(results, indent=2))
    logger.info("%s", json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
