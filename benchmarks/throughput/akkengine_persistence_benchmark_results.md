<!--
AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
Copyright (C) 2026 Swift Storm Studio

This Source Code Form is subject to the terms of the Mozilla Public
License, v. 2.0. If a copy of the MPL was not distributed with this
file, You can obtain one at http://mozilla.org/MPL/2.0/.
-->

# AkkEngine ART 永続化ベンチマーク結果

計測日 2026年11月28日。対象は `SPECv5` の `671b26d` を起点とするローカル作業ツリー。
ART MemTable を使った単体 AkkEngine で、障害確認、SST スナップショット、同期 WAL、フラッシュ時の WAL 回収を比較した。

## 計測条件

- Windows、NTFS 上の NVMe、Intel Core i5-12500H（12コア、16論理プロセッサ）。clang-cl の Release ビルド（`/O2 /Ob2 /DNDEBUG`）。
- ART MemTable 64 shard、1・4・8・16ワーカー。キー16 B、値128 B。Cluster、Blob、VersionLog は無効。SST 構成では Manifest を有効にし、明示的にフラッシュした。
- 1構成あたり7回の中央値。各試行で新しいデータディレクトリを使い、同じキー集合と試行ごとの乱数 Seed（`70403 + 試行番号`）を各実装で使用した。試行内の構成順はシャッフルした。
- ランダムは全キーを対象とし、担当固定は MemTable の shard 範囲をワーカーごとに分けた。ワーカーは CPU に固定した。1ワーカーの担当固定はランダムと同条件なので、ランダムの行にまとめた。
- 主比較は32,768キー。点読み取りは API ごとに全ワーカー合計524,288件。`getBatchInto` は256キーずつ呼び出し、結果のキー件数を ops/s に換算した。計測前に値を確認し、計測中の MemTable／SST ヒット数を統計で確認した。SST 読み取りはフラッシュ後にキャッシュをウォームアップした。
- WAL 構成の主比較は `INLINE + ALWAYS + SYNCED`、WAL shard 数はワーカー数。WAL の初期投入は計測外で `ENQUEUED` を使い、`forceSync` 後に再オープンした。計測対象の新規・更新 `put` は各128件で同期完了を待った。WAL なしの主比較は各32,768件。
- 空トランザクションは `begin` から `rollback` までを1ワーカーで1,000回計測した。16ワーカーの主比較ではこの工程を `put` とフラッシュの前に配置し、1・4・8ワーカー比較では最後に配置した。`begin` が MemTable を切り替えるため、SST 有効化だけの `put` 速度は別の単独計測で比較する。

| 測定段階 | 対象 |
| --- | --- |
| 変更前 (`baseline`) | 障害確認の最適化前。ACR、PointReadGate、PointWriteGate、分散 Mutation Epoch を含む |
| 障害フラグ (`phase1`) | WAL・SST・FlushPool の障害フラグと点読み取りでの障害確認の整理。SST の所有型スナップショットを使用 |
| SST 読み取り改善後 (`current`) | 借用スナップショットと初回 SST 公開前の取得省略を含む。WAL 回収変更前 |
| WAL 回収変更後 (`adopted`) | WAL ディレクトリ列挙を1回に集約した最終ビルド |

## 結果

### 障害確認と SST スナップショット

16ワーカー・ランダム時のスループット（ops/s）。M は100万、k は1,000を表す。

| 構成（MemTable ヒットの `get`） | 変更前 | 障害フラグ | SST 読み取り改善後 |
| --- | --- | --- | --- |
| RAM | 22.99M | 24.33M | 24.36M |
| WAL | 641.8k | 22.58M | 22.76M |
| SST | 1.10M | 2.74M | 24.23M |
| WAL＋SST | 641.0k | 2.75M | 22.24M |
| SST（SST カタログ公開後） | 1.10M | 2.74M | 22.47M |

SST ファイルから読む場合の `get` は、改善後で SST のみが **1.28M ops/s**、WAL＋SST が **1.40M ops/s**。共有 Block Cache の LRU mutex と L0 の候補探索は残存コストの候補。

| 構成（SST 読み取り改善後） | `getInto` ops/s | `getBatchInto` キー/s | 空トランザクション/s |
| --- | --- | --- | --- |
| RAM | 22.91M | 30.56M | 28.7k |
| WAL | 21.01M | 29.82M | 28.1k |
| SST | 21.45M | 31.87M | 22.5k |
| WAL＋SST | 21.13M | 29.62M | 23.9k |

### スレッド数と担当固定

SST 読み取り改善後の MemTable ヒット `get`（ops/s）。

| スレッド | アクセス | RAM | WAL | SST | WAL＋SST |
| --- | --- | --- | --- | --- | --- |
| 1 | ランダム | 3.42M | 3.38M | 3.51M | 3.47M |
| 4 | ランダム | 12.55M | 11.57M | 12.41M | 11.35M |
| 4 | 担当固定 | 15.80M | 16.98M | 16.51M | 16.70M |
| 8 | ランダム | 16.04M | 15.54M | 14.92M | 15.58M |
| 8 | 担当固定 | 21.96M | 20.82M | 21.48M | 19.78M |
| 16 | ランダム | 24.36M | 22.76M | 24.23M | 22.24M |
| 16 | 担当固定 | 34.07M | 34.69M | 33.55M | 34.10M |

### 新規・更新 `put`

16ワーカー・ランダム、WAL 無効、131,072キーの単独計測（ops/s）。更新と新規を各131,072件測り、空トランザクションとフラッシュを計測に含めていない。

| 構成 | 操作 | 変更前 | 障害フラグ | SST 読み取り改善後 |
| --- | --- | --- | --- | --- |
| RAM | 新規 | 5.81M | 5.82M | 5.96M |
| RAM | 更新 | 6.27M | 6.12M | 5.98M |
| SST | 新規 | 968.7k | 5.64M | 5.60M |
| SST | 更新 | 947.6k | 5.81M | 6.01M |

主比較の同期 WAL では、16ワーカー・ランダムの改善後で WAL が新規 **201**／更新 **206 ops/s**、WAL＋SST が新規 **185**／更新 **165 ops/s**。各 `put` が同期完了を待つ費用が残る。

### Group Commit と同期 WAL の内訳

16ワーカー、ランダム、WAL のみ、初期4,096キーから新規・更新を各128件ずつ計測。実行方式と閾値は同一 DLL の設定で切り替え、全方式で `SYNCED` ACK を使用した。以下は新規 `put`。閾値の基準は `groupN=128`、`groupMicros=100`、`groupBytes=4,194,304`。

| WAL shard | INLINE ops/s | ASYNC + ON_SYNC_ACK ops/s | ASYNC + ALWAYS ops/s | ON_SYNC_ACK p50 / p95 / p99 (ms) | ON_SYNC_ACK 同期回数 / 1同期あたり件数 |
| --- | --- | --- | --- | --- | --- |
| 1 | 94 | 982 | 1,038 | 10.7 / 22.5 / 23.8 | 10 / 12.8 |
| 2 | 122 | 739 | 695 | 15.7 / 29.9 / 33.1 | 21 / 6.1 |
| 4 | 170 | 516 | 470 | 26.5 / 41.9 / 45.6 | 41 / 3.1 |
| 8 | 199 | 415 | 395 | 33.1 / 55.0 / 63.1 | 68 / 1.9 |
| 16 | 217 | 322 | 333 | 43.5 / 74.1 / 81.4 | 96 / 1.3 |

WAL shard を増やすにつれ、同期1回でまとめられる件数が減った。別試行で `groupN`、`groupMicros`、`groupBytes` を個別に変更した。WAL 1 shard の `ON_SYNC_ACK` では `groupMicros=400` が **1,051 ops/s、p99 23.4 ms** だった。

工程別プロファイルは計測用 DLL で別に取得した。キュー待ちは1件あたり、同期と置換の時間は1バッチあたりの平均を各試行で算出して中央値を取った。

| 実行方式 | WAL shard | キュー待ち (ms) | WAL 本体同期 (ms) | Checkpoint 同期 (ms) | Checkpoint 置換 (ms) |
| --- | --- | --- | --- | --- | --- |
| INLINE | 1 | 0.00 | 2.91 | 5.59 | 1.63 |
| INLINE | 16 | 0.00 | 5.20 | 10.06 | 18.46 |
| ASYNC + ON_SYNC_ACK | 1 | 2.51 | 2.85 | 5.68 | 1.48 |
| ASYNC + ON_SYNC_ACK | 16 | 11.22 | 5.84 | 9.78 | 11.25 |

### フラッシュ時の WAL 回収

WAL＋SST、16ワーカー・ランダム、WAL 16 shard、`INLINE + ALWAYS + SYNCED`。同じ計測処理を入れた2ビルドで、WAL のディレクトリ列挙を shard ごとから1回に集約した前後を比較した。フラッシュ時間は呼び出し側の経過時間。回収処理とチェックポイント用 mutex の待ち時間は全ワーカーの合計。SST 数は各計測終了時の生存ファイル数。

| 項目 | 回収変更前 | 回収変更後 |
| --- | --- | --- |
| 32,768件のフラッシュ | 1.051 秒 | 0.477 秒 |
| WAL 回収処理 | 845.03 ms | 10.84 ms |
| 回収境界の計算 | 0.231 ms | 0.262 ms |
| Manifest 更新 | 132.21 ms | 251.36 ms |
| Checkpoint mutex 待ち | 4.945 秒 | 0.480 秒 |
| フラッシュ終了時の SST 数 | 9 ファイル | 26 ファイル |
| 計測中の Compaction 完了 | 11 回 | 4 回 |
| 新規128件の put＋フラッシュ完了 | 1.356 秒 | 1.150 秒 |

RAM への影響は131,072キー・16ワーカーで、各試行の `get` を4,194,304件に延ばして再確認した。WAL 回収変更前後で **18.04M → 18.71M ops/s**。

### Read Promotion

ART 64 shard、SST のみ、Compaction 停止、4,096キー。全行をフラッシュし、SST から全行を1回読んで再フラッシュした。各7回で同じ結果になった。

| Promotion | 初回フラッシュ後 | 再フラッシュ後 | SST 総バイト数 |
| --- | ---: | ---: | ---: |
| 無効 | 64ファイル | 64ファイル | 123,440 → 123,440 B |
| 有効 | 64ファイル | 128ファイル | 123,440 → 246,880 B |

専用キャッシュ案と Clean Record 案の性能比較は今回の測定範囲外。

## 検証と計測データ

最終ビルドの関連 CTest は13件すべて成功。WAL・SST・FlushPool の障害伝播、並行ローテーションと WAL 回収、Sequence 可視性、トランザクション排他、Compaction 中の SST 寿命を確認した。チェックポイント置換途中はファイル状態を再現した。実機での電源断試験は未実施。

計測データの保存先は `%TEMP%/akkara-skiplist-19f2bbf-1795660100620/persistence-opt/`。

| データ | ファイル |
| --- | --- |
| 16スレッド、1・4・8スレッドの主比較 | `core-summary.csv`、`scaling-summary.csv` |
| 新規・更新 put 単独、RAM 再測定 | `clean-writes-summary.csv`、`sustained-ram-summary.csv` |
| Group Commit、閾値、処理工程 | `group-summary.csv`、`group-tune-summary.csv`、`group-stage-timing.csv` |
| WAL 回収、Read Promotion | `prune-compare-summary.csv`、`promotion-trials.csv` |
| 回帰検証 | `ctest-adopted.log` |

`*-summary.csv` に対応する各試行は `*-trials.csv` に保存している。
