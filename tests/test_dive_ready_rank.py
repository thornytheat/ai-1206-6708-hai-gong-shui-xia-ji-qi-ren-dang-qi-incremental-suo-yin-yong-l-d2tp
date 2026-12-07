"""Unit tests for dive_ready_rank module."""

from __future__ import annotations

from decimal import Decimal
import math
import unittest

from subsea_rov_index.core import PolicyWeightUnityError, default_config_dir, load_json_config, validate_ranking_weights_unity
from subsea_rov_index.dive_ready_rank import DiveReadyRankService, RankableCandidate
from subsea_rov_index.dive_ready_rank.welford_scorer import (
    WelfordAccumulator,
    fit_epoch_welford_reference,
    normalize_feature_value,
    score_batch_invariant,
)


class TestDiveReadyRank(unittest.TestCase):
    def _candidate(
        self,
        hull_id: str,
        slot_id: str,
        fused_score: float,
        metrics: dict[str, float],
    ) -> RankableCandidate:
        return RankableCandidate(
            canonical_hull_id=hull_id,
            slot_id=slot_id,
            deck_bay="A-STERN-LARS",
            depth_rating_m=3200,
            fused_score=fused_score,
            feature_metrics=metrics,
            is_padded=False,
        )

    def test_welford_large_constant_offset_matches_decimal_reference(self) -> None:
        values = [1_000_000.1, 1_000_000.2, 1_000_000.3, 1_000_000.4]
        acc = WelfordAccumulator("thruster_health")
        for v in values:
            acc.update(v)
        stat = acc.finalize()

        dec_vals = [Decimal("1000000.1"), Decimal("1000000.2"), Decimal("1000000.3"), Decimal("1000000.4")]
        dec_mean = sum(dec_vals) / Decimal(len(dec_vals))
        dec_var = sum((x - dec_mean) ** 2 for x in dec_vals) / Decimal(len(dec_vals))

        self.assertGreater(stat.variance, 0.0)
        self.assertAlmostEqual(stat.mean, float(dec_mean), places=9)
        self.assertAlmostEqual(stat.variance, float(dec_var), places=10)

    def test_zero_variance_constant_feature_produces_finite_zero(self) -> None:
        acc = WelfordAccumulator("tether_margin")
        for _ in range(5):
            acc.update(42.0)
        stat = acc.finalize()
        self.assertEqual(stat.variance, 0.0)
        z = normalize_feature_value(42.0, stat, eps=1e-12)
        self.assertEqual(z, 0.0)
        self.assertTrue(math.isfinite(z))

    def test_batch_invariance_single_vs_mixed_padded_batch_within_1e9(self) -> None:
        policy = load_json_config(default_config_dir() / "rov_deck_policy.json")
        feature_rows = [
            {"thruster_health": 0.95, "tether_margin": 0.88, "crane_clearance": 0.91, "ips_affinity": 0.82},
            {"thruster_health": 0.84, "tether_margin": 0.78, "crane_clearance": 0.85, "ips_affinity": 0.75},
            {"thruster_health": 0.98, "tether_margin": 0.94, "crane_clearance": 0.95, "ips_affinity": 0.91},
        ]
        ref = fit_epoch_welford_reference(
            feature_rows=feature_rows,
            feature_names=("crane_clearance", "ips_affinity", "tether_margin", "thruster_health"),
            epoch_seq=1,
            config_hash="hash-ref-1",
        )
        target = self._candidate("ROV-HMS-02", "S1", 0.0325, feature_rows[0])
        other_a = self._candidate("ROV-DLW-01", "S2", 0.0210, feature_rows[1])
        other_b = self._candidate("ROV-KP-04", "S3", 0.0410, feature_rows[2])

        res_single = score_batch_invariant([target], ref, policy)
        res_padded = score_batch_invariant(
            [
                other_a,
                target,
                RankableCandidate.padding_dummy(0),
                other_b,
                RankableCandidate.padding_dummy(1),
            ],
            ref,
            policy,
        )
        self.assertEqual(res_padded.padded_masked_count, 2)
        self.assertEqual(res_padded.active_candidate_count, 3)

        single_score = res_single.items[0].readiness_score
        batched_item = [item for item in res_padded.items if item.canonical_hull_id == "ROV-HMS-02"][0]
        self.assertLess(abs(single_score - batched_item.readiness_score), 1e-9)

    def test_all_padded_candidates_return_empty_pool(self) -> None:
        policy = load_json_config(default_config_dir() / "rov_deck_policy.json")
        ref = fit_epoch_welford_reference([], ("thruster_health",), epoch_seq=1, config_hash="h-pad")
        res = score_batch_invariant(
            [RankableCandidate.padding_dummy(0), RankableCandidate.padding_dummy(1)],
            ref,
            policy,
        )
        self.assertEqual(res.status, "EMPTY_CANDIDATE_POOL")
        self.assertEqual(res.padded_masked_count, 2)
        self.assertEqual(res.items, ())

    def test_ranking_weights_decimal_unity_enforced(self) -> None:
        with self.assertRaises(PolicyWeightUnityError):
            validate_ranking_weights_unity(
                {
                    "thruster_health": "0.4000",
                    "tether_margin": "0.3000",
                    "crane_clearance": "0.2000",
                    "ips_affinity": "0.2000",
                }
            )

    def test_non_finite_feature_values_do_not_produce_nan_score(self) -> None:
        policy = load_json_config(default_config_dir() / "rov_deck_policy.json")
        svc = DiveReadyRankService(policy_cfg=policy)
        ref = svc.fit_and_register_reference(
            [{"thruster_health": 0.9, "tether_margin": 0.9, "crane_clearance": 0.9, "ips_affinity": 0.9}],
            epoch_seq=1,
            config_hash="h-nan",
        )
        cand = self._candidate(
            "ROV-HMS-02",
            "S-INF",
            0.02,
            {"thruster_health": float("nan"), "tether_margin": float("inf"), "crane_clearance": 0.9, "ips_affinity": 0.9},
        )
        res = svc.rank_candidates([cand], reference=ref)
        self.assertEqual(len(res.items), 1)
        self.assertTrue(math.isfinite(res.items[0].readiness_score))


if __name__ == "__main__":
    unittest.main()
