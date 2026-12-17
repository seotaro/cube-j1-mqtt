# Feature Specification: 係数・単位 (tier3) を必ず取得し、 積算電力量を正しいスケールで publish する

**Feature Branch**: `055-energy-scale-tier3`
**Created**: 2026-12-17
**Status**: Implemented (実機 verify 済み)
**Input**: 2026-12-17、 HA OS の Mosquitto へ移行した直後、 HA の `Cumulative Energy Fwd` が 286,8xx kWh と家庭用として過大で、 瞬時電力 1.2〜1.8 kW に対し 30 分で約 6 kWh 増えていた (期待値は 0.6〜0.9 kWh)。

## 原因

- `decide_epc_tier` の default は tier3 (0xD3 係数 / 0xE1 単位) が 60 cycle ごと、 tier4 (0xEA/0xEB 定時積算電力量、 spec 018) が 30 cycle ごとで、 同時に該当すると tier4 が優先される
- 60 の倍数は必ず 30 の倍数でもあるため、 spec 018 以降 **tier3 は一度も選ばれていなかった**。 `tests/unit/test_epc_tier.py` の docstring にあった「tier3 は cycle 120 で取得」も同じ理由で成立していなかった
- 結果として `coeff = 1` / `unit_kwh = 1.0` の初期値のまま `apply_energy_scale` が適用され、 積算電力量 (`energy_forward` / `energy_reverse` / `*_fixed`) が raw 値そのままの kWh として publish されていた
- 実機メーターの単位はおそらく 0x01 (0.1 kWh) で、 publish 値は実際の 10 倍になっている (raw 286829 → 正しくは 28682.9 kWh)

## Requirements

- **FR-001**: tier4 に負けた tier3 は次の cycle に繰り延べる。 default (60 / 30) で 600 cycle 中 tier3 が 10 回、 tier4 が 20 回 (= tier4 は 1 回も削らない)。 tier4 無効 (`epc_tier4_every = 0`) のときは繰り延べ不要で従来どおり
- **FR-002**: 単位 (0xE1) を一度も受信していない間 (`scale_known = False`) は毎 cycle tier3 を選ぶ (tier4 より優先)。 tier3 frame にも tier1 (0xE7/0xE8) が同梱されるため (spec 033)、 瞬時電力・電流の publish は止まらない
- **FR-003**: `scale_known = False` の間は積算電力量とその定時 timestamp (`energy_*_kwh`、 `energy_*_fixed_kwh`、 `energy_*_fixed_ts`) を publish しない (live / 救済 backfill とも)。 誤スケール値を一度でも送ると HA の `total_increasing` 統計がメーターリセットと誤認するため (`drop_unscaled_energy`)
- **FR-004**: 単位を初めて受信したとき `energy scale: coefficient=… unit_kwh=…` を log に出す
- **NFR-001**: `scale_known` は process 内で保持し、 Wi-SUN 再接続では落とさない (`coeff` / `unit_kwh` と同じ scope)
- **NFR-002**: Python 2.7 stdlib のみ (constitution II)

## Success Criteria

- **SC-001**: bridge 起動後、 最初の成功 cycle で `energy scale:` log が出る
- **SC-002**: `cubej/<device_id>/energy_forward` が起動前の約 1/10 (単位 0.1 kWh の場合) になり、 以後 30 分の増分が瞬時電力の積分と桁で一致する
- **SC-003**: 起動直後〜単位取得までの間に誤スケールの積算値が 1 件も publish されない

## Verify 結果 (2026-12-17)

- ユニットテスト `tests/unit/test_energy_scale_tier3.py` 10 件 pass、 `tests/unit` + `tests/integration` 全 620 件 pass
- 実機 deploy (e74d656 相当、 `ALLOW_UNCOMMITTED=1` のため version は `1.0.0+unknown`)、 07:33:32 UTC bridge 再起動:
  - SKSCAN が 1 周目 (d=6〜11) で PAN を拾えず 60s 後に再試行、 07:38:10 `wisun_joined` (spec 055 とは無関係の既知挙動)
  - 07:38:13 `energy scale: coefficient=1 unit_kwh=0.1` — 最初の成功 cycle で単位取得 (**SC-001 達成**)。 メーターに 0xD3 は無く係数 1
  - 07:38:13 / 07:38:43 の poll は瞬時電力・電流のみで積算値なし (**SC-003 達成**)
  - 07:40:44 `energy_forward_kwh: 28683.2` / `energy_reverse_kwh: 2.2` (修正前 07:31:52 は 286831.0 / 22.0) — ちょうど 1/10 (**SC-002 達成**)
  - `mqtt_bridge.stderr.log` 生成なし

## 移行時の注意 (HA)

- 本修正の deploy 時点で積算電力量の publish 値が約 1/10 に下がる。 HA の長期統計 (`total_increasing`) はこれをメーターリセットとして扱い、 下がった後の値全体を新しい増分として加算する可能性がある
- 修正前に記録された統計は 10 倍のスケールなので、 deploy 後に HA の「開発者ツール → 統計」で該当 sensor の長期統計を削除 (または修正) してから HA のエネルギーダッシュボードに登録する

## Assumptions

- 低圧スマート電力量メータの 0xE1 (積算電力量単位) は必須プロパティであり、 応答に必ず含まれる。 0xD3 (係数) は無ければ 1 として扱う (従来どおり)
- 0xE1 が取得できないメーターでは積算電力量が publish されなくなる。 その場合は log の `energy scale:` 不在で判別できる

## 関連参照

- spec 011 C (EPC tier rotation)、 spec 018 (tier4 定時積算電力量)、 spec 033 (全 cycle に tier1 を同梱)
- テスト: `tests/unit/test_energy_scale_tier3.py`、 `tests/unit/test_epc_tier.py`
