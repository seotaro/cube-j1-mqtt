# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 概要

NextDrive Cube J1（サービス終了済み）を Home Assistant 用スマートメーター MQTT ブリッジとして再利用するツール。Cube J1 内蔵の Wi-SUN モジュール（BP35C0、SKSTACK-IP 互換コマンド）で B ルートから ECHONET Lite 計測値を取得し、MQTT（HA Auto-Discovery 対応）で publish する。上流 `tsuyopon123/cube-j1-mqtt` の派生（`enkunkun/cube-j1-mqtt` を経由）。本 repo の remote は `origin` = `seotaro/cube-j1-mqtt`。

原則は `.specify/memory/constitution.md` が最優先。特に NON-NEGOTIABLE の 2 点:
- **Python 2.7 stdlib のみ**（pip 不可）。MQTT クライアント・シリアル制御・HTTP サーバはすべて自前実装。テストは Python 3 だが、被テストコードは 2.7/3 両対応を維持する（`from __future__ import print_function`、`_TEXT_TYPES`、`BaseHTTPServer`/`urlparse` の import fallback 等の既存パターンに倣う。f-string・型ヒント・py3 専用 API は不可）。
- **USB ブート構造を壊さない**: `CubeJMTS.txt` + `production_tool/` の既存 8 ファイルの名前と役割は据え置き。

## Commands

```sh
# テスト（repo root から。tests/conftest.py が production_tool/ を sys.path に追加し `import mqtt_bridge as mb` で読む）
python3 -m pip install -r tests/requirements.txt
python3 -m pytest tests/unit tests/integration
python3 -m pytest tests/unit/test_diag_state.py::test_initial_snapshot_includes_zero_counters_uptime_and_version
python3 -m pytest tests/benchmark          # pytest-benchmark

ruff check .

# 実機への hot deploy（ADB over TCP :5555、mqtt_bridge.py のみ push → mqtt_ha_bridge service 再起動 → 10s 後に生存確認）
scripts/adb_push_update.sh [<cube_j1_ip>]   # default 192.168.1.103

# 初回導入用 USB 作成（secrets/{config.json,wpa_supplicant.conf} があれば上書き。secrets/ は gitignore）
scripts/prepare_usb.sh <usb_mount_path>
```

`embed_git_hash.sh`（上記 2 スクリプトから呼ばれる）は `git fetch origin main` 後、**`origin/main` の sha** を `BRIDGE_GIT_HASH` に埋め込み、push 後に `"unknown"` へ戻す。`mqtt_bridge.py` が `origin/main` と異なると失敗する（local HEAD ではなく公開済みの版をバージョンとして報告するため）。remote 名は `BRIDGE_REMOTE` で変更可、オフライン時は `ALLOW_UNCOMMITTED=1`（`unknown` を埋め込む）。つまり deploy 前に commit + `origin` の main への push が必要。

## アーキテクチャ

実装はほぼすべて単一ファイル `production_tool/mqtt_bridge.py`（~5000 行）。Cube J1 上では `/data/local/mqtt_bridge.py` として Android init service `mqtt_ha_bridge`（`mqtt_ha_bridge.rc`）で常駐する。`production_tool/production_tool` は USB 起動時に走る Android shell launcher で、ADB/Wi-Fi 設定、bridge と config の `/data/local/` へのコピー、`wisund` 等の純正デーモン無効化（`/dev/ttyS1` を占有するため）を行う。

- **設定**: `/data/local/config.json` → `apply_defaults(cfg)` で optional キーの default を補完。上流の必須 9 キーは減らさない。新しい tunable は必ず `apply_defaults` に default を置き、`tests/unit/test_apply_defaults_spec_*.py` / `test_config_defaults.py` でピン留めする。default 値変更のコメントには根拠となる spec 番号と実測値を残す慣習。
- **メインループ（`main()`）**: 同期的なシリアル I/O で SKSTACK コマンド（`skcommand`、SKSCAN/SKJOIN/SKSENDTO 等）を発行し、ERXUDP 応答を待って ECHONET Lite フレームをデコード（`decode_measurements`）→ MQTT publish。ERXUDP timeout 連続時の強制 reconnect、rejoin backoff、noise skip、burst（realtime）モード、EPC tier によるポーリング対象の出し分けなど、多数の spec が積み重なった状態機械になっている。挙動の意図は該当 spec を読むこと。
- **テスト容易性の設計**: 判断ロジックは副作用のない純関数（`compute_*`、`should_*`、`classify_*`、`epcs_for_tier` 等）や小さな状態クラスに切り出し、I/O 境界と分離してユニットテストする（TDD 必須）。新ロジックもこの形で追加する。
- **スレッド**: MQTT は送信ワーカ + keepalive ワーカに分離（`MQTTClient`、`mqtt_threading_enabled`）、管理 Web UI（`AdminServer`/`AdminHandler`、Basic Auth、既定無効、port 8080）も別 thread。計測パスをブロックしないことが原則（constitution IV）。
- **観測性**: `DiagState` がカウンタ類を集約し `snapshot(now)` の内容を `cubej/<device_id>/diag/<key>` へ publish、`DIAG_SENSOR_DEFS` から HA discovery を生成。ローカルログは `JsonLogger` による JSON Lines（`/data/local/mqtt_bridge.log`、ローテーションあり）。uncaught traceback は `sys.excepthook` で `/data/local/mqtt_bridge.stderr.log` に記録（init が stderr を捨てるため）。
- **MQTT トピック**: 計測 `cubej/<device_id>/<sensor>`、診断 `cubej/<device_id>/diag/<key>`、discovery `homeassistant/sensor/<device_id>/<sensor>/config`。

## 開発フロー（spec-kit）

`/speckit-specify` → `/speckit-clarify` → `/speckit-plan` → `/speckit-tasks` → `/speckit-implement`。各機能は `specs/NNN-<name>/`（spec.md / plan.md / tasks.md / data-model.md 等）に記録され、コード中のコメントも `spec 0NN` / `FR-00N` で参照する。挙動変更は実機 A/B（Grafana/gcx の実測）で効果を確認してから default に昇格させるのが通例。ベンダ資料（BP35A1/BP35C0 コマンドリファレンス PDF）は `docs/vendor/`、監査記録は `docs/audits/`。

実機の確認:

```sh
adb connect <ip>:5555
adb shell cat /data/local/mqtt_bridge.log
adb shell cat /data/local/mqtt_bridge.stderr.log
curl -u admin:<pw> http://cube-j1.home.arpa:8080/api/diag   # admin UI 有効時。port は 8080（8000 ではない）
```

## DIAG metric 追加時の必須手順 (= 4 段 pipeline 全段 update)

cube-j1 メトリクス pipeline は **bridge → MQTT broker → telegraf (compose repo) → Prometheus** の 4 段。 bridge 側 (= 本 repo) で `DIAG_SENSOR_DEFS` に entry を追加するだけでは Prometheus / Grafana に届かない。 telegraf の `topics = [...]` 明示列挙への追加が必須。

spec 037/042/044 で連続 3 回この手順を見落とし、 metric が Prometheus に 3 日反映されない事故が発生 (= 2026-06-30 検証で発覚、 compose commit 0ba5dba1 で fix)。 新 metric 追加 spec では必ず以下 checklist を遵守。

### 新 numeric metric 追加 checklist

1. **bridge side** (= 本 repo `production_tool/mqtt_bridge.py`):
   - `DiagState.__init__` で counter 初期化
   - `on_<event>` method 追加
   - `snapshot(now)` で `out["<key>"] = value` (0 でも publish したい時は zero-omit pattern から外す)
   - `DIAG_SENSOR_DEFS` に `(sid, name, unit, dev_class, state_class, "diagnostic")` 追加
2. **compose side** (= `~/git/compose/telegraf/telegraf.conf`):
   - `[[inputs.mqtt_consumer]]` の `topics` list に `"cubej/+/diag/<new_key>"` を追加
   - jj 5 step push (= `~/.claude/rules/jj-workflow.md` 参照)
   - deploy-webhook で telegraf 自動 restart (= 数秒〜数分)
3. **verify** (= 必ず両方):
   - bridge `/api/diag` (= `curl -u admin:<pw> http://cube-j1.home.arpa:8080/api/diag` 経由、 **port 8080**) で値が snapshot に入っているか
   - gcx (= `gcx --context cloud metrics series '{__name__=~"cube_j1_smart_meter_<key>.*"}'`) で metric series 存在 + query 値確認

### 新 string metric 追加時

上記に加え telegraf の `[[processors.starlark]]` namepass = `["mqtt_diag_str"]` の Python source 内で field 変換 (= mode を数値 mapping、 ts を unix epoch 等)。 詳細は `~/.claude/projects/-Users-tendo-git-cube-j1-mqtt/memory/feedback-compose-telegraf-pipeline.md` を参照。

### verify methodology の重要原則

- **gcx で `result: []` (= vector empty) = 「0 件発火」 ではなく「pipeline drop」 を必ず疑う**。 spec 038 Phase 1 で「EVENT 21 = 0 件 / 42h」 と誤判定して spec close した事故 (= 2026-06-30 reopen、 実際は 67 件 / 24h 計上) の root cause がこれ。
- gcx empty → bridge `/api/diag` 直接 snapshot で実値を確認 → 値あれば pipeline drop 確定 → telegraf.conf 確認

### 関連参照

- memory `feedback-compose-telegraf-pipeline` = pipeline 全 4 段の詳細
- memory `feedback-phase1-event21-zero-erxudp-rx-dominant` = 🚫 INVALIDATED、 反面教師として残置
- audit findings `docs/audits/2026-06-27-bp35a1-skstack-ip-vs-bridge.md` = spec 037/042/044 の verify 状況

## Active Technologies

- Python 2.7（Cube J1 ターゲット）、テストは Python 3.11+ + Python 2.7 stdlib のみ（`logging`, `logging.handlers`, `json`, `socket`, `struct`, `termios`, `select`, `threading`, `time`）。テスト側は `pytest`（host のみ） (001-bridge-observability)

## Recent Changes

- 001-bridge-observability: Added Python 2.7（Cube J1 ターゲット）、テストは Python 3.11+ + Python 2.7 stdlib のみ（`logging`, `logging.handlers`, `json`, `socket`, `struct`, `termios`, `select`, `threading`, `time`）。テスト側は `pytest`（host のみ）
