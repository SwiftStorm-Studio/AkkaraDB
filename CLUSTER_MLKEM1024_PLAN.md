# Native Cluster の ML-KEM-1024 移行計画

## 採用方式

`TransportMode::SECURE` を TLS 1.3 に移行し、鍵確立のグループを純粋な `MLKEM1024` に固定する。ノードの相互認証には ML-DSA-87 の Raw Public Key（RPK、RFC 7250）を使い、現在と同じくクラスタのノード ID に公開鍵をピン留めする。TLS が一時鍵の生成、ハンドシェイクの署名と鍵確認、レコード暗号化を担う。初回リリースでは常にフルハンドシェイクを行い、セッション再開と 0-RTT は無効にする。[TLS 1.3](https://www.rfc-editor.org/rfc/rfc9846.html) · [RFC 7250](https://www.rfc-editor.org/rfc/rfc7250.html) · [IETF ML-KEM for TLS 1.3](https://datatracker.ietf.org/doc/draft-ietf-tls-mlkem/)

現行の X25519 は一時鍵によるセッション鍵確立と、固定鍵によるノード認証の両方を担う。ML-KEM-1024 は共有秘密を確立するため、ノードが固定秘密鍵を所有していることは ML-DSA-87 の署名で確認する。TLS 1.3 の `Finished` と RPK 検証を使うことで、鍵確認や認証のための独自ハンドシェイク設計を省ける。[NIST FIPS 203](https://csrc.nist.gov/pubs/fips/203/final) · [NIST FIPS 204](https://csrc.nist.gov/pubs/fips/204/final)

この計画は Native Cluster の Raft と非 Raft レプリケーションを対象とする。`PLAIN` の設定と制約、公開 API サーバーの Mbed TLS、JVM の gRPC/TLS、Raft・レプリケーションのアプリケーションメッセージと永続データ形式は維持する。TLS の導入に伴い、`SECURE` のワイヤ形式、公開鍵ピン、ネイティブ SDK の関連型は切り替わる。既存クラスタはメンテナンス枠で全ノードを切り替える前提とする。

Raft と非 Raft の両方に実装済み。Cluster の TLS プロトコル識別子は v1 の `akkaradb-cluster/1` とする。TLS の入出力は接続ごとに直列化し、ソケット待機はロックの外で行う。接続やクラスタの停止時はキャンセル通知で待機を解除する。公開鍵の設定、対応するシード形式、ビルド依存は [`SPEC.md`](SPEC.md) と [`README.md`](README.md) に記載した。

## 現行実装と変更箇所

| 現行実装 | 移行内容 |
| --- | --- |
| 旧 `SecureChannel.cpp` と `SecureChannel.hpp` | 静的・一時 X25519、BLAKE2b ベースの鍵導出、XChaCha20-Poly1305 の独自チャネルを、[`ClusterTls.cpp`](akkara/akkengine/src/crypto/ClusterTls.cpp) の TLS ストリームに置き換えた。旧チャネルの公開ヘッダと API は廃止した。配置や永続データの照合に使う長さ付き BLAKE2b-256 は [`Hash.cpp`](akkara/akkengine/src/crypto/Hash.cpp) に移し、ハッシュ値の互換性を維持する。 |
| [`Identity.cpp`](akkara/akkengine/src/crypto/Identity.cpp)、[`Identity.hpp`](akkara/akkengine/include/akk/crypto/Identity.hpp)、[`ClusterConfig.hpp`](akkara/akkengine/include/akk/engine/cluster/ClusterConfig.hpp) | 保存される `AKKID01` シード、そこから導出する 32 バイトの X25519 公開鍵、`ClusterPeerPublicKeyPin` を更新する。設定の `nodeId` と暗号鍵由来の識別子を区別する。 |
| [`ReplicationClient.cpp`](akkara/akkengine/src/engine/cluster/ReplicationClient.cpp) と [`ReplicationServer.cpp`](akkara/akkengine/src/engine/cluster/ReplicationServer.cpp) | 両端の独自 Hello（70 / 86 バイト）と暗号化フレームを取り除き、TLS 上で既存レプリケーション Hello とフレームを流す。再接続、ACK、再開転送の動作を維持する。 |
| [`RaftTransport.inc`](akkara/akkengine/src/engine/cluster/detail/raft/RaftTransport.inc)、[`RaftPeerTransport.inc`](akkara/akkengine/src/engine/cluster/detail/raft/RaftPeerTransport.inc)、[`RaftServer.inc`](akkara/akkengine/src/engine/cluster/detail/raft/RaftServer.inc) | 同じ TLS ストリームを Raft の consensus・forward・control 接続で使う。リクエスト権限グループと witness も対象にする。 |
| [`ClusterRuntime.cpp`](akkara/akkengine/src/engine/cluster/ClusterRuntime.cpp)、[`NodeResourceBudget.hpp`](akkara/akkengine/include/akk/engine/cluster/detail/NodeResourceBudget.hpp)、[`SPEC.md`](SPEC.md) | 既定の鍵ファイル、ノード単位のハンドシェイク資源枠、運用設定を更新する。`secure.identitySeedPath` と `secure.pinnedPeers` は引き続き実行時の設定として扱う。 |

## 実装と検証の順序

### 1. TLS と依存関係の実証

- OpenSSL 3.5 LTS 系の保守パッチ版を候補にする。Windows の Git 同梱 OpenSSL 3.5.6 とメモリ BIO を使った確認では、TLS 1.3 の純粋な `MLKEM1024` と ML-DSA-87 の双方向 RPK 認証が成立した。発信側と着信側のピンをそれぞれ誤った鍵に替えると、該当側で検証に失敗した。次段階に進む条件は、製品用の Windows x64／Linux ビルドと TCP ソケットで同じ結果を再現し、Cluster 用の ALPN と既存の接続期限も確認すること。[OpenSSL 3.5 のグループ定義](https://github.com/openssl/openssl/blob/openssl-3.5/providers/common/capabilities.c) · [OpenSSL の RPK 検証 API](https://docs.openssl.org/3.5/man3/SSL_get0_peer_rpk/)
- 依存条件は OpenSSL 3.5 以上。鍵の読み込みと TLS を同じ基盤ライブラリに置き、OpenSSL の実体を共有する。PGO の学習用ビルドを別に構成する場合も、同じ依存の探索条件を渡す。静的リンクを使う配布物では OpenSSL の共有ライブラリの配布が不要になり、動的リンクを選ぶ場合は実行ホストに対応するランタイムを置く。配置や既存データの比較に使う BLAKE2b-256 のために Monocypher を引き続き使用する。配布検証では SDK をクリーン環境で利用し、Cluster プラグイン、JNI、API が同居する場合のロードも確認する。該当する構成は [`AkkaraDependencies.cmake`](cmake/AkkaraDependencies.cmake)、[`AkkaraTargets.cmake`](cmake/AkkaraTargets.cmake)、[`AkkaraPackaging.cmake`](cmake/AkkaraPackaging.cmake)。

### 2. ノード鍵とピン留め

- ノードごとに新しい ML-DSA-87 の 32 バイトシードを安全な乱数で生成する。ファイル識別子は AKKID01、既定ファイル名は cluster.identity.v2 とする。既存の AKKID01 シードを指定した場合も、公開鍵は ML-DSA-87 として導出される。ファイルは作成時点から所有者限定にし、同期と原子的な確定を維持する。同時起動や生成途中の異常終了から再試行しても、確定済みの鍵が置き換わらないことをテストする。不正な形式のファイルを指定した起動は理由を返して停止する。[NIST FIPS 204 §3.1](https://nvlpubs.nist.gov/nistpubs/fips/nist.fips.204.pdf) · [OpenSSL の ML-DSA 鍵 API](https://docs.openssl.org/3.5/man7/EVP_PKEY-ML-DSA/)
- `pinnedPeers` にはノード ID と ML-DSA-87 の公開鍵を登録する。設定側の鍵表現を 2,592 バイトの標準の公開鍵エンコードに統一し、TLS 上の RPK は RFC 7250 の `SubjectPublicKeyInfo` としてライブラリで処理する。公開鍵とフィンガープリントの書き出し方法を用意し、フィンガープリントにはアルゴリズムを区別できる情報を含める。旧 SDK で構築したピンや `NodeIdentity` を渡す呼び出し側は更新・再ビルドが必要。クラスタの `uint64_t` のノード ID、メンバー構成、クラスタ／グループ ID は引き継ぐ。
- 発信側は接続相手のノード ID に対応するピンを照合する。非 Raft で相手の ID が後続 Hello まで分からない経路は、許可済みピンのいずれかと TLS 中に照合し、Hello の ID に対応するピンと再照合する。着信側も相手の RPK と秘密鍵の所持を TLS 中に確認し、後続 Hello でピンとノード ID を結び付ける。既存の allowlist、Raft membership、cluster/group/role/policy の検証を通ってから、投票・転送・複製・ACK を処理する。ピンの照合は TLS の検証コールバックで行い、ピンのない相手や RPK を提示しない相手は接続を閉じる。[OpenSSL の RPK 検証 API](https://docs.openssl.org/3.5/man3/SSL_get0_peer_rpk/)

### 3. TLS ストリームと Cluster への組み込み

- TLS 1.3、`MLKEM1024`、ML-DSA-87 の相互 RPK 認証を両端で必須にする。Cluster 専用の ALPN を定め、未選択や不一致は拒否する。暗号スイートは `TLS_AES_256_GCM_SHA384` を採用案とする。`SECURE` ポートで ALPN、鍵、グループ、署名などの検証に失敗した場合は切断し、旧方式や `PLAIN` へのフォールバックを無効にする。
- Raft と非 Raft に共通の内部 TLS ストリームを、既存のフレーム境界の下に置く。非 Raft には送信元スレッドと受信ループが同じ接続を使う経路があるため、`SSL` 操作は接続ごとに直列化する。非ブロッキング I/O で `WANT_READ` / `WANT_WRITE` を扱い、ソケット待機中は `SSL` の操作ロックを保持しない。部分読み書きとリトライ中のバッファの寿命、全二重通信、シャットダウン時のキャンセル、ソケットと TLS オブジェクトの破棄順をテストする。[OpenSSL のスレッド安全性](https://docs.openssl.org/3.5/man7/openssl-threads/)
- TLS とアプリケーション Hello の両方に既存の接続・RPC 期限を渡し、残り時間を各待機で再計算する。Raft はノードあたりの共有枠、非 Raft は現在の固定ワーカーと待機枠を出発点にする。現在の Raft の 64 KiB はアプリケーション Hello の受信枠でもあるため、TLS 内部の認証前の確保量を別途見積もり、TLS メッセージ／バッファの上限と同時ハンドシェイク数を組み合わせてノード全体を制限する。失敗やシャットダウン時に枠を解放し、受付や選挙の実行経路を待たせない。

ML-KEM-1024 の公開鍵と暗号文は各 1,568 バイト。ML-DSA-87 の相互認証まで含めると、鍵共有と双方の公開鍵・署名の素材だけで 17,574 バイトとなる。実際のハンドシェイクには SPKI、拡張、TLS レコードなどが加わるため、現行の 156 バイトの独自 Hello と比較して接続時の転送量が増える。TLS の分割、CPU 時間、実際の通信量を段階 4 で測る。[FIPS 203 Table 3](https://nvlpubs.nist.gov/nistpubs/fips/NIST.FIPS.203.pdf) · [FIPS 204 Table 2](https://nvlpubs.nist.gov/nistpubs/fips/nist.fips.204.pdf)

### 4. リリース判定

| 検証 | 通過条件 |
| --- | --- |
| ハンドシェイクと認証 | 正しい鍵で両端が `MLKEM1024` と ML-DSA-87/RPK を確認できる。欠落・不一致のピン、鍵は正しいが別 ID を名乗る相手、別クラスタ／グループ、旧 `SECURE`、`PLAIN`、ALPN 不一致、許可外グループ、途中切断、破損データは処理開始前に拒否される。 |
| クラスタ回帰 | [`cluster_smoke_test.cpp`](benchmarks/smoke/cluster_smoke_test.cpp) の Raft 選挙・経路選択・learner／witness・要求転送、非 Raft の鍵ピン・並行接続・再接続・スナップショット、ノード資源枠を対象にする。`PLAIN` の対象ケースも実行する。既存データディレクトリを使う切替と再起動で、適用位置と ACK の意味が保たれる。 |
| 別ホストでの動作 | LAN と WAN 相当の遅延・損失・帯域制限で、現行版と新方式の接続確立 p50/p95/p99、接続 1 本の通信量、ノードの CPU/RSS、再接続ストームからの復帰時間、定常時の複製スループットを比べる。選挙、RPC と再接続の期限、転送枠が配置条件に合うことを確認する。 |
| 配布と運用 | Windows / Linux のクリーン環境で SDK と Cluster をロードし、依存ライブラリ不足や必要機能の無効化を起動時に検出できる。`SPEC.md` §15.5、`secure.*` 設定表、配布手順に新しい鍵の生成・配布・事前点検・切り戻しを記載する。 |

Windows の OpenSSL 3.5.6 で、ピン不一致・別ノード ID・`PLAIN` 接続の拒否、無応答の相手に対する停止、並行接続と再接続、Raft 選挙、非 Raft の生存監視、暗号化した並行トランザクション、ノードの受信資源制限を確認した。

Stripe 可用性テストの初回書き込みは、旧 X25519 ビルドと `PLAIN` でも失敗した。追試で、メタデータ Raft の提案を追加した後に試験設定の 500 ms の ACK 期限を超え、結果不明が返ることを確認した。試験の ACK 期限は製品既定の 5 秒を使う。

parity の 2 回目の引き継ぎ後は、同じ停止ノードへのシャード読み取りと読み取り修復にそれぞれ約 5 秒かかり、復元済みの値を転送期限内に返せなかった。接続済みのシャードで復元できる場合は再接続を待たず、未接続の修復先は直ちに失敗として記録するよう修正した。Windows のループバックでは、元の 3 秒の転送期限で parity と RAID10 の `PLAIN`／`SECURE`、複数スペアの可用性テストが通過した。読み取り整合性と読み取り修復の統計も確認した。

Linux（WSL）では OpenSSL 3.5.5 を静的リンクし、TLS 認証、Raft 選挙、接続期限、非 Raft の生存監視を確認した。検証に使った Ubuntu の静的 OpenSSL には、配布元の依存である zlib と jitterentropy もリンクした。

Windows と Linux のインストール済み SDK に対して、外部 CMake プロジェクトからリンクし、2,592 バイトの ML-DSA-87 公開鍵を生成できることを確認した。物理 LAN／WAN での性能計測と、API／JNI を同梱した配布物の検証は残る。

## 既存クラスタの切替

1. 新しいバイナリを配る前に、各ノードで新しい鍵を生成し、公開鍵だけを信頼できる経路で配る。ノード ID とフィンガープリントの対応を照合し、witness や要求転送の接続先も含めてピンの不足を事前に検出する。旧バイナリ、旧設定、旧鍵ファイルは切り戻し用に確保する。
2. メンテナンス枠で書き込みの受け付けを止め、保留中のコミットと複製進捗を確認して全ノードを停止する。新ビルドと新しいピン・シードの組を適用し、クォーラム、リーダー選出、複製追従、正常な読み書きを確認して受付を再開する。旧版と新版の `SECURE` は相互接続できないため、混在したままのローリング更新はリリース条件に含めない。
3. 書き込み再開前に問題が出た場合は、全ノードを停止し、旧バイナリ・設定・鍵の組に戻す。新方式で書き込みを受け付けた後の切り戻しは、対象の旧ビルドで同じ永続データを開けることをリハーサルで確認してから手順化する。通信方式の切替に合わせたデータの削除や再生成は不要とする。
