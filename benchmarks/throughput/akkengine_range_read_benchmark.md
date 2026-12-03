<!--
AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
Copyright (C) 2026 Swift Storm Studio

This Source Code Form is subject to the terms of the Mozilla Public
License, v. 2.0. If a copy of the MPL was not distributed with this
file, You can obtain one at http://mozilla.org/MPL/2.0/.
-->

# AkkEngineのNative Range Read

## 実装経路とコスト

| 層 | 開始時とソースの寿命 | 行・ブロックごとの処理 |
| --- | --- | --- |
| `AkkEngine::scan` / `scanLocalStorage` | OperationGuardでcloseと同期し、バックグラウンド障害・VersionLog回復・確定シーケンスを確認する。トランザクション可視性の共有ロック中に範囲と永続化ソースを捕捉する。公開scanは統計カウンターも1回更新する。 | メモリとSSTの先頭を比較し、同一キーなら大きいSequenceを選び、同値ではメモリを優先する。勝者のTombstoneを除外する。公開行はキーと値のSpanを返す。 |
| `MemTable::RangeIterator` | ハッシュシャードごとにpublishedのatomic shared_ptrを取得し、activeとimmutable backendを所有する。`PINNED_SNAPSHOT`ではシャード共有ロックも保持する。SequenceとSST世代の捕捉後、BackendのGeneratorを作り、最初の可視行まで進める。 | 単一ソースは合流なし。複数ソースは先頭の最小ヒープからpopし、同じキーのソースをまとめ、バックエンドを各1回resumeして次の値をpushする。比較回数はソース数とVersionの重なりに依存する。外部へ借用するデータはバックエンドの所有で保持する。 |
| ART | 短い排他ロックでrootを捕捉し、mutableではCOW epochとactive snapshot数を進める。完了・破棄でsnapshot数を戻す。境界の所有コピーとDFSのスタックを確保する。 | 圧縮prefixで境界を枝刈りし、範囲内はノード順にDFSする。可視Versionから借用RecordViewを1件ずつyieldする。行単位のmutexやshared_ptr操作はない。Writerは必要に応じてCOWする。 |
| SkipList | 下限をスキップリンクで探索する。可変・凍結状態を捕捉しコルーチンが境界を所有する。 | レベル0のリンクをacquire loadし、上限・Version可視性を判定する。凍結時はVersionの読み方が簡略化される。 |
| B+Tree | 設定により可変木のストリーミング、共有ロック下のRecordView集約、バッチ集約を選ぶ。凍結時は葉から直接走査する。 | 葉内のスロットとVersionを巡回する。集約モードの一時配列が所有するのはViewで、キー・値本体はソースから借用する。 |
| Wormhole | 可変木は共有ロック下でリーフをたどり、必要な整列順を作って一時配列にRecordViewを捕捉する。ロックはyield前に解放する。凍結木は整列済み。 | 可変木は捕捉したViewをyieldし、凍結木は直接ストリームする。未整列リーフの順序を初めて公開するときはatomic CASが発生する。 |
| SST Catalog / Iterator | atomic shared_ptrで世代を捕捉する。L0は区間Index、下位Levelはファイル境界で候補を選ぶ。CatalogがReaderを所有し、Iteratorはその世代を保持する。 | ファイル間のヒープでunsigned bytesのキーとSequenceを比較する。Reader内・ファイル間の複数Versionを解決した後、必要ならTombstoneを除外する。 |
| SSTReader / Block Cache | ファイルのブロックIndexを下限で二分探索する。各ブロックでLRUの担当区画にアクセスし、ミス時に同期I/O、CRC、解凍・prefix復元、構造検証を行う。 | ブロックを1つのshared_ptrで保持し、Offset表からレコードを走査する。同一ブロックの行ごとにキャッシュ検索やpin取得は行わない。内部ReaderはブロックからSpanを借用し、Managerは採用行を必要な場合に所有化する。 |
| BufferArena / ArenaGenerator | 公開scanのCoroutineは呼び出し元のBufferArenaに確保する。`withArena`によるTLSの切替は生成中だけで、resumeのたびには行わない。Arenaは必要時にブロックを追加し、reset後は再利用できる。 | 通常のメモリ行はViewを返す。従来の公開scanは可視行ごとにBackend、StoredScan、公開scanのCoroutineを経由していた。現在はStoredScanの中間Coroutineを経由しない。SSTはさらにReaderのresumeがあり、重複やTombstoneのぶんだけ可視行数との差が生じる。 |
| Blob | Blob有効時はscanの捕捉から完走・例外・破棄までReadPinを保持する。 | Blob flagの行だけ参照をdecodeし、Blobを照合・読込してBufferArenaへコピーする。countはBlobの解決を行わない。 |

`scanLocalStorage`はローカルストレージを走査する。`scan`はクラスタ構成では別のQueryReader経路に分岐し、分散セッションと各パーティションの結果を合流する。公開APIの可視性と所有権、永続化形式の変更はない。

## 実装と採否

- SSTReaderにブロックを借用する内部行走査を追加した。公開のSSTReaderとSSTManagerが返すSSTRecordは所有型のまま。従来、キーと値が空でない1行について、Readerの所有化、ヒープへのコピー、ヒープ先頭からのコピーで計6回のベクター確保が発生した。重複のない行では変更後はManagerでの2回になり、キー16 B・値128 Bならペイロードコピーを432 Bから144 Bに減らした。Catalogの所有下でReaderを参照するため、候補ファイルごとの追加shared_ptrも省いた。
- メモリとSSTのVersion合流をCursorに移し、公開scanとcountで中間Coroutineを省いた。同一キーのSequence優先順位とTombstone判定を共通化した。単一MemTableソースは同じ先読みタイミングを保ったままヒープを省く。
- countはSST候補がない場合にメモリの可視行から直接数え、SST候補がある場合も勝者のキー・Sequence・Flagsで処理する。SSTの値ベクターを確保しない。ブロック解凍・検証は値を含むブロック全体に対して行われる。
- ARTの既定設定では、スキャン専用の4 KiB Arenaと管理オブジェクトを作らず、Coroutineフレームを1回だけ確保する。明示的なArenaサイズ設定は引き続き利用される。長寿命のScanをPoint Read用Hazard Pointerに載せず、BackendとCatalogの所有を保持する。
- ヒープ根の直接更新は試作し、64シャード・1,024行で1スレッドは約17%増、16スレッドは約11%減だった。並列での低下と分岐・コード量の増加を考慮し、複数ソースでは従来のヒープを採用した。Winner Tree、Loser Tree、重複しないソースの連結、先読み、Batch APIは今回実装していない。ハッシュシャードの範囲が重なる構成では連結による一般的な高速化はできない。

## 再現条件とCSV

WindowsのIntel Core i5-12500H（12コア、16論理CPU）、clang-cl Release、131,072キー、16 Bキー、128 B値、固定Seed `0xA44A5EED`。キーは順序を表す末尾を持ち、挿入順をシャッフルする。Blob、VersionLog、コンパクションは計測用フィクスチャで無効。各条件で全範囲を消費して件数を照合し、値のバイトをチェックサムに加えた。copyはスレッド内で再利用するバッファへ全キー・値を連結し、Viewの走査と分けた。ベンチマークのバックエンド直接・MemTable直接は `UINT64_MAX` の可視VersionのView、エンジンは固定された公開前線を使用する。初期データではどちらも各キー1Versionで、Version Retention設定の等価性までは仮定していない。

各条件は予熱後に7回。CPU使用率はプロセスCPU時間÷経過時間で、複数コアの合計を示す。Peakはフィクスチャ構築を含むプロセスのPeak Working Set。Latencyはサンプリングした各試行のp50/p95/p99の中央値。countのstart/first欄と空範囲のfirst欄は該当なし。ColdはエンジンのDecoded Block Cacheの容量を0とした測定で、OSファイルキャッシュは残り得る。`physical_versions_in_range`はフィクスチャ内の範囲内物理Version数で、Index探索、範囲外の先読み、同一行の再アクセスの回数は含まない。

ビルドターゲットは `akkaradb_akkengine_range_read_benchmark`。同じ計測バイナリを別ディレクトリに配置し、変更前の作業ツリーからビルドしたDLLと変更後DLLを切り替える。ランナーは条件ごとに実行順を交互にし、raw CSVと7回の中央値CSVを生成する。

```powershell
cmake --build builds/read-scaling --target akkaradb_akkengine_range_read_benchmark
py -3 benchmarks/tools/run_range_read_experiment.py core results/range-read/core.csv results/range-read/before results/range-read/after
```

- [計測プログラム](akkengine_range_read_benchmark.cpp)と[実験ランナー](../tools/run_range_read_experiment.py)
- SSTの行コピー単独比較 [各試行](../../results/range-read/sst-stage.csv)・[中央値](../../results/range-read/sst-stage-median.csv)
- 不採用のヒープ更新 [各試行](../../results/range-read/heap-stage.csv)・[中央値](../../results/range-read/heap-stage-median.csv)
- Cursorと単一ソースの段階 [各試行](../../results/range-read/fused-stage.csv)・[中央値](../../results/range-read/fused-stage-median.csv)

## 変更前後

ART、1シャード、ランダム1,024件範囲の比較。単位はM records/s。複数Versionのケースは範囲当たり768件が論理的に可視で、範囲内には1,792件の物理Versionがある。

| レイヤー・ケース | 1 thread | 16 threads |
| --- | ---: | ---: |
| ART直接 | 3.79 → 5.10 | 55.70 → 52.00 |
| MemTable直接 | 4.60 → 4.57 | 52.58 → 52.98 |
| RAM | 3.91 → 4.95 | 49.19 → 46.24 |
| WAL | 2.88 → 4.21 | 46.37 → 37.26 |
| SST有効・MemTableヒット | 3.80 → 3.79 | 46.96 → 39.10 |
| WAL＋SST有効・MemTableヒット | 3.42 → 3.58 | 46.05 → 52.14 |
| SSTヒット・Warm | 1.99 → 6.45 | 23.47 → 50.97 |
| SSTヒット・Decoded Cache無効 | 1.43 → 2.03 | 8.22 → 8.19 |
| MemTable＋SST | 3.02 → 4.45 | 29.88 → 42.03 |
| 複数Immutable MemTable | 2.87 → 3.29 | 37.68 → 38.29 |
| 複数L0 | 2.29 → 5.62 | 19.57 → 40.58 |
| 複数Version・Tombstone | 1.50 → 2.39 | 13.13 → 18.50 |
| SSTのみ・キーと値を呼び出し側でコピー | 2.79 → 3.87 | 20.87 → 37.74 |
| SSTのみ・count | 3.47 → 10.71 | 23.04 → 74.88 |
| MemTable＋SST・count | 4.20 → 6.90 | 31.94 → 59.76 |

Warm SSTの1,024件scanは16 threadsで22,916 → 49,772 scans/s、p50 615 → 302 µs、p99 1,545 → 735 µs。countは22,496 → 73,123 counts/s、p50 610 → 182 µs、p99 4,803 → 636 µs。この条件の変更後は1 → 16 threadsでscanが7.9倍、countが7.0倍に伸びた。

ARTのフレーム確保単独の比較では、64シャード・16 threads・64件で5.13 → 7.14 M records/s、p50 154.5 → 126.0 µs。1件では183,455 → 236,864 scans/s。一方、同じ64シャード・16 threadsの1,024件では22.53 → 18.23 M records/s、p50 647 → 644 µsだった。固定費削減は短い範囲で効いた。長い範囲のスループットは全条件では改善していない。1シャードのRAMの重複測定、実装を変更していないSkipListとB+Treeの直接走査にもばらつきが出ている。

| ART RAM・64シャード・16 threads | Scans/s | M records/s | p50 µs |
| --- | ---: | ---: | ---: |
| 0件 | 230,736 → 235,925 | 0 → 0 | 63.7 → 53.0 |
| 1件 | 187,435 → 230,527 | 0.187 → 0.231 | 64.9 → 54.0 |
| 64件 | 81,352 → 106,717 | 5.21 → 6.83 | 160.6 → 124.0 |
| 1,024件 | 22,798 → 22,441 | 23.34 → 22.98 | 632.7 → 625.7 |
| 65,536件 | 422 → 390 | 27.66 → 25.56 | 32,655 → 34,573 |
| Full Scan | 196 → 224 | 25.75 → 29.33 | 75,151 → 60,892 |

バックエンド直接の変更後1,024件は、1 threadでART 5.10、SkipList 9.96、B+Tree 6.68、Wormhole 11.81 M records/s。16 threadsでは順に52.00、78.80、57.09、43.39 M records/s。ここでは同じキー列と値を使った。可変Wormholeの事前集約は、直接走査が短い範囲で有利でも、その比率で並列性能が伸びるとは限らない。

- [全測定の各試行](../../results/range-read/phase-core.csv)・[中央値](../../results/range-read/phase-core-median.csv)には開始p50、先頭行p50、総p50/p95/p99、論理MiB/s、CPU使用率、Peak Working Set、同一／非重複範囲、範囲0～Full Scan、4／8 threads、16シャードを収録。
- [SST countの値省略の各試行](../../results/range-read/count-check.csv)・[中央値](../../results/range-read/count-check-median.csv)
- [ARTフレーム確保の各試行](../../results/range-read/art-allocation-stage.csv)・[中央値](../../results/range-read/art-allocation-stage-median.csv)

## プロファイルと残存コスト

変更後のStorage Module測定をWindows CPU Samplerで別実行した。1件のメモリ走査では `RtlAllocateHeap` が排他サンプルの18.0%、ARTのトラバースが29.8%。1,024件ではARTのトラバース40.1%、Version選択15.4%、DFSスタックのpush 13.2%だった。1,024件のWarm SSTではヒープ割り当て32.6%、コピー14.7%、SSTManagerのadvance自体8.1%、Readerの行走査5.5%。これはサンプルの内訳で、割り当て回数の計測値ではない。SSTManagerの所有型出力、ARTの境界・DFSスタック確保、各シャードのSnapshot開始、複数ソースのヒープ操作が残る。

- メモリの [1件](../../results/range-read/profile-after-scan-1/functions/functions.csv)・[1,024件](../../results/range-read/profile-after-scan-1024/functions/functions.csv)
- SSTの [1件](../../results/range-read/profile-after-scan.sst-1/functions/functions.csv)・[1,024件](../../results/range-read/profile-after-scan.sst-1024/functions/functions.csv)

各条件の総ヒープ確保回数・容量、物理I/Oの回数、範囲外の先読みを含む物理行の走査回数は未計測。CSVの確保に関する実測はPeak Working Setで、行の確保数と容量は実装から数えた。通常Point Read/Writeへの同期・Index管理の追加はない。WALフィクスチャはINLINE、ON_SYNC_ACKでデータを投入し、測定前に一括同期した。本測定の一部はCTestと同時に実行しており、変動の大きい差分は独立した再測定と併せて評価する。

## Point Read、Writer、Flush

ART・64シャードの16 threadsの点操作では、RAM putは6.99 → 6.82 M ops/s（p99 13.8 → 13.7 µs）、WAL＋SSTのMemTable hit getは16.87 → 16.80 M ops/s、SSTのgetは1.87 → 1.88 M ops/s、SSTのgetIntoは1.98 → 2.00 M ops/s。RAM getIntoは初回で19.46 → 15.39 M ops/sだった。順序を入れ替えて各300 msで再測定すると16.10 → 17.52および17.52 → 17.93 M ops/sで、初回の低下は再現しなかった。同じ再測定でRAM getは16.26 → 16.00および16.90 → 16.32 M ops/s、p99は両方1.3 µsだった。Tx begin/endは、16件のSnapshot予約がフィクスチャのメモリ容量内に収まるよう両版の計測用上限を2 GiBに設定し、16 threadsで16.19 → 27.02 K tx/s。この差は最終構成全体の比較値。131,072行の強制Flushは368 → 381 ms（356 → 344 K records/s）。

Writer併走の再測定は16 Scan threadsと1 Writerで各250 ms。Writerは範囲外のキーを連続更新した。

| 範囲 | Scan M records/s | Writer put K ops/s | Writer p99 µs |
| --- | ---: | ---: | ---: |
| 64件 | 5.58 → 6.85 | 449 → 456 | 6.6 → 6.7 |
| 1,024件 | 20.54 → 22.51 | 930 → 850 | 3.4 → 4.3 |

1,024件の飽和併走では、scanは約10%伸び、putは約9%低下した。単独putとの差があるため、併走時に回帰なしとは判断していない。

- 点操作 [各試行](../../results/range-read/points.csv)、Tx／Flush [各試行](../../results/range-read/points-tail.csv)・[中央値](../../results/range-read/points-tail-median.csv)
- RAM get／getIntoの再測定 [通常順](../../results/range-read/point-recheck-forward-median.csv)・[逆順](../../results/range-read/point-recheck-reverse-median.csv)
- Writer併走再測定 [各試行](../../results/range-read/writer-recheck.csv)・[中央値](../../results/range-read/writer-recheck-median.csv)

## 正当性の検証

clang-cl Releaseビルドと `git diff --check` を確認した。Standaloneの回帰テストで、同一キーのSequence選択とTombstone、unsignedキー順、境界、COMMIT_ORDER／APPLIED、並列Snapshot、Flush／Compaction、Blob GC、Transaction Visibilityを確認した。新しい回帰テストではWEAK_ORDEREDとPINNED_SNAPSHOTの両方で、未開始のscanを破棄するとcloseが進むこと、開始済みのMemTable＋SST scanがclose中に完走してから操作を解放することを確認した。[CTest全体の実行ログ](../../results/range-read/ctest.log)

Clusterの範囲読み取り関連は対象10件を実行し、初回の8件と、再実行したTransaction SnapshotおよびGlobal Queryが通過した。Global Queryの同一Sequence置換テストは変更前DLLでも一時文字列を指すSpanによって失敗したため、テストデータの寿命を修正した。期待値は維持した。[Clusterの対象テスト](../../results/range-read/ctest-cluster-range.log)・[再実行](../../results/range-read/ctest-cluster-recheck.log)・[変更前の再現](../../results/range-read/cluster-before-global-query.log)

追加検証ではWindows Releaseに登録された119件を実行した。最初の実行ジョブの105件と、再開した14件を合わせ、初回は110件通過、8件失敗、1件タイムアウトだった。再開した14件には1,050件のトランザクション保持とクラッシュ復旧を含み、すべて通過した。初回の失敗項目の再実行では、エンジン回復とパーティション配置が通過した。[初回105件](../../results/range-read/ctest-full.log)・[再開14件](../../results/range-read/ctest-remaining.log)・[失敗項目の再実行](../../results/range-read/ctest-retry.log)

追加検証で見つけたテスト側の問題を修正した。エンジン回復の総合テストと各サブコマンドは固定の一時パスを再利用するため、CTestの共有ロックで直列化した。Raftスナップショットのテストは追記ACKと非同期の適用完了を別々に検証する。Mirror Recoveryは容量制限を検出したAPIの結果コードと永続的な保留状態を確認する。回復フェンシングでは意図的に破損させるファイルをフィクスチャ内に置き、次の実行から隔離した。Stripeメタデータのテストはスナップショットが作成された状態で、履歴が再起動後も一致することを検証する。

再実行とフィクスチャ修正後の結果を統合すると、119件中114件通過、4件失敗、1件タイムアウト。残った5件は変更前のNative DLLでも同じ箇所で再現した。比較ではClusterバックエンドとテスト実行ファイルを共通にした。

| 残ったテスト | 結果 |
| --- | --- |
| `akkaradb_cluster_smoke_test` | RAID10のホットスペア再構築待ち |
| `akkaradb_cluster_recovery_fencing_test` | StripeメタデータのRaft peerハンドシェイク |
| `akkaradb_raft_log_retention_test` | 後から起動したFollowerの空状態スナップショット待ち |
| `akkaradb_cluster_placement_options_test` | 新しいホルダーへの移行でタイムアウト |
| `akkaradb_cluster_partition_raft_test` | 同じ移行フィクスチャで配置の拡張に失敗 |

エンジン回復6件、Mirror Recovery、Raftスナップショット整合性は修正後のCTestで通過した。Stripeメタデータのリーダー切り替えと履歴復元は `--stripe-metadata-snapshot` で単独実行して通過した。

[119件の集計CSV](../../results/range-read/verification-results.csv)・[フィクスチャ修正後のCTest](../../results/range-read/ctest-fixture-recheck.log)・[変更前DLLの対照結果](../../results/range-read/ctest-baseline-failures.csv)・[Stripeメタデータの単独検証](../../results/range-read/stripe-metadata-snapshot-recheck.log)

### 残ったCluster失敗の再調査

- 回復フェンシングではテストが手組みするRaftハンドシェイクに配置グループの識別子 `PLACEMENT-STATE3` が欠けていた。製品側の互換性チェックは維持し、テストを修正した。[回復フェンシングとPreVote](../../results/range-read/fencing-recheck.log)
- 空状態のRaftスナップショットでは、まだ結果状態が記録されていないときに、結果ストアの世代番号0と非ゼロのRaft位置を送っていた。受信側はこの組み合わせを拒否する。取得した結果ストアのスナップショットから世代番号と有効期限の下限を使うよう修正した。空状態のFollower同期、履歴復元、新しいパーティションホルダーへの移行を含むRaftログ保持CTestが通過した。[修正前の送信ログ](../../results/range-read/raft-empty-diagnostic-ctest.log)・[修正後のCTest](../../results/range-read/raft-retention-fix.log)
- RAID10では、回収に必要な確認が停止ノードから得られないと、同じワーカーの再構築処理までスキップしていた。未確認世代を保持して回収を再試行しながら、再構築も進めるよう修正した。劣化書き込みのテストはメタデータリーダーで非同期の再構築状態を観測するよう修正した。

回復フェンシング（9.73秒）、Raftログ保持（187.15秒）、配置オプション（71.46秒）、パーティションRaft（201.92秒）はCTestで通過した。ART・MemTable・SSTのStandalone回帰4件も通過した。[Clusterの再検証ログ](../../results/range-read/verification-fixes-ctest.log)・[Standaloneの再検証ログ](../../results/range-read/verification-native-recheck.log)

総合テストではホットスペア再構築を通過した後、Raftの受信ステージング破損テストで新たに停止した。この失敗も変更前DLLで再現した。CRCを確認する前にインストール意図を永続化していたため、再送で回復できる破損が再オープンを要求する障害になっていた。受信ステージングを事前に一巡して検証し、検証済みのファイルに対してインストール意図を永続化する。意図の永続化後に生じた障害には既存の回復規則を適用する。破損の注入後に受信側が再送分を適用し、Blobの値が一致することを単独実行で確認した。[変更前の単独再現](../../results/range-read/snapshot-staging-baseline.log)・[修正後の単独実行](../../results/range-read/snapshot-staging-fix.log)

最終修正後にCluster総合テスト（997.42秒）、Raftスナップショット境界と整合性、Raftログ保持（178.25秒）がすべて通過した。元の全件実行と修正後の再実行を合わせ、登録された119件すべての通過を確認した。[最終修正後のCTest](../../results/range-read/verification-staging-ctest.log)・[全119件の集計](../../results/range-read/verification-results.csv)

## 変更ファイル

- エンジンのscan、Source捕捉、合流 [AkkEngineRead.cpp](../../akkara/akkengine/src/engine/AkkEngineRead.cpp)・[AkkEnginePointRead.inc](../../akkara/akkengine/src/engine/detail/AkkEnginePointRead.inc)・[AkkEngineScanSupport.inc](../../akkara/akkengine/src/engine/detail/AkkEngineScanSupport.inc)
- メモリの走査 [MemTable.cpp](../../akkara/akkengine/src/engine/memtable/MemTable.cpp)・[ARTMemTable.cpp](../../akkara/akkengine/src/engine/memtable/ARTMemTable.cpp)・[ARTMemTable.hpp](../../akkara/akkengine/include/akk/engine/memtable/ARTMemTable.hpp)・[ArenaGenerator.hpp](../../akkara/akkengine/include/akk/core/utils/ArenaGenerator.hpp)
- SSTの走査 [SSTManager.cpp](../../akkara/akkengine/src/engine/sstable/SSTManager.cpp)・[SSTManager.hpp](../../akkara/akkengine/include/akk/engine/sstable/SSTManager.hpp)・[SSTReader.cpp](../../akkara/akkengine/src/engine/sstable/SSTReader.cpp)・[SSTReader.hpp](../../akkara/akkengine/include/akk/engine/sstable/SSTReader.hpp)
- Clusterの回復と再構築 [RaftSnapshots.inc](../../akkara/akkengine/src/engine/cluster/detail/raft/RaftSnapshots.inc)・[AkkEngineClusterBootstrap.cpp](../../akkara/akkengine/src/engine/AkkEngineClusterBootstrap.cpp)・[AkkEngineSnapshots.inc](../../akkara/akkengine/src/engine/detail/AkkEngineSnapshots.inc)・[AkkEngineStripeMaintenance.inc](../../akkara/akkengine/src/engine/detail/AkkEngineStripeMaintenance.inc)・[cluster_smoke_test.cpp](../smoke/cluster_smoke_test.cpp)
- 回帰検証 [sst_integrity_regressions.inc](../smoke/detail/sst_integrity_regressions.inc)・[cluster_global_queries_test.inc](../smoke/detail/cluster_global_queries_test.inc)
- 測定 [akkengine_range_read_benchmark.cpp](akkengine_range_read_benchmark.cpp)・[run_range_read_experiment.py](../tools/run_range_read_experiment.py)・[AkkaraBenchmarksAndTests.cmake](../../cmake/AkkaraBenchmarksAndTests.cmake)
