"""spec 055: 係数 (0xD3) / 単位 (0xE1) を必ず取得し、 未取得の間は積算電力量を publish しない。

旧実装は tier3_every=60 / tier4_every=30 で、 60 の倍数は必ず 30 の倍数でもあり
tier4 が優先されるため tier3 が一度も選ばれず、 coeff=1 / unit_kwh=1.0 のまま
積算電力量を publish していた (実機メーターの単位は 0.1 kWh で 10 倍の値になった)。
"""
import mqtt_bridge as mb


# ---------------------------------------------------------------------------
# decide_epc_tier: tier4 と衝突した tier3 は次 cycle に繰り延べる
# ---------------------------------------------------------------------------

def test_tier3_deferred_to_next_cycle_when_tier4_wins():
    assert mb.decide_epc_tier(cycle_number=60) == "tier4"
    assert mb.decide_epc_tier(cycle_number=61) == "tier3"


def test_tier3_deferred_right_after_startup_tier4():
    assert mb.decide_epc_tier(cycle_number=0) == "tier4"
    assert mb.decide_epc_tier(cycle_number=1) == "tier3"


def test_tier3_runs_once_per_tier3_interval_with_defaults():
    tiers = [mb.decide_epc_tier(cycle_number=c) for c in range(600)]
    assert tiers.count("tier3") == 10
    # tier4 (30 分境界) は 1 回も削らない
    assert tiers.count("tier4") == 20


def test_tier3_not_deferred_when_cycle_31_follows_non_tier3_tier4():
    # cycle 30 は tier4 だが tier3 の番ではない → 31 は繰り延べ対象外
    assert mb.decide_epc_tier(cycle_number=31) == "tier1"


def test_no_deferral_when_tier4_disabled():
    assert mb.decide_epc_tier(cycle_number=60, tier4_every=0) == "tier3"
    assert mb.decide_epc_tier(cycle_number=61, tier4_every=0) == "tier1"


def test_tier3_takes_priority_while_scale_unknown():
    for c in (0, 1, 5, 30, 60):
        assert mb.decide_epc_tier(cycle_number=c, scale_known=False) == "tier3"


# ---------------------------------------------------------------------------
# drop_unscaled_energy: 単位未取得の間は積算電力量を落とす
# ---------------------------------------------------------------------------

_FULL = {
    "power_w": 1200,
    "current_r_a": 8.0,
    "current_t_a": 6.0,
    "energy_forward_kwh": 286829.0,
    "energy_reverse_kwh": 22.0,
    "energy_forward_fixed_kwh": 286825.0,
    "energy_reverse_fixed_kwh": 22.0,
    "energy_forward_fixed_ts": "2026-12-17T16:30:00+09:00",
    "energy_reverse_fixed_ts": "2026-12-17T16:30:00+09:00",
}


def test_drop_unscaled_energy_removes_energy_keys_when_scale_unknown():
    out = mb.drop_unscaled_energy(dict(_FULL), scale_known=False)
    assert out == {"power_w": 1200, "current_r_a": 8.0, "current_t_a": 6.0}


def test_drop_unscaled_energy_keeps_everything_when_scale_known():
    assert mb.drop_unscaled_energy(dict(_FULL), scale_known=True) == _FULL


def test_drop_unscaled_energy_does_not_mutate_input():
    src = dict(_FULL)
    mb.drop_unscaled_energy(src, scale_known=False)
    assert src == _FULL


# ---------------------------------------------------------------------------
# 単位 0x01 (0.1 kWh) の tier3 応答で以後の積算値が正しくスケールされる
# ---------------------------------------------------------------------------

def test_unit_from_tier3_scales_following_energy():
    tier3 = mb.decode_measurements({0xE1: [0x01]})
    assert tier3["unit_kwh"] == 0.1
    assert "coefficient" not in tier3  # 0xD3 なし (= 係数 1)
    raw = 286829
    tier2 = mb.decode_measurements({0xE0: list(bytearray(
        [(raw >> 24) & 0xFF, (raw >> 16) & 0xFF, (raw >> 8) & 0xFF, raw & 0xFF]))})
    m = mb.apply_energy_scale(tier2, 1, tier3["unit_kwh"])
    assert abs(m["energy_forward_kwh"] - 28682.9) < 1e-6
