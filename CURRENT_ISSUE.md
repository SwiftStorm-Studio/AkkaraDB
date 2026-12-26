AkkaraDB — TODO (2026/12/14)

2026/08/22のTODOをSPECv5 (30b2d44) の実装に基づいて再整理。

P0 — TLS / Authentication

* [x]	デフォルトPSK (DEFAULT_CLUSTER_PSK) の削除
* [x]	PSK / Certificate認証方式の明示的な選択
* [x]	Certificate認証で verifyPeer=true かつCA未指定の場合は即エラー
* [x]	不完全なcert/key設定を拒否
* [x]	BIOの recv() == 0 を正常EOFとして扱う

P1 — Socket

* [x]	TCP connect timeoutの追加
  * POSIXの poll() と Windowsの select() に期限を設定
  * EINTR時も期限を維持し、複数アドレスで接続予算を分配
  * 既定値は5秒。同期DNS解決時間は対象外
* [x]	recv() == 0 をconnection resetではなく正常EOFとして扱う
* [x]	Winsock errorから std::errc へのマッピング改善
  * 接続と送受信の主要なエラーを変換し、未知のエラーはsystem_categoryで保持

P2 — Crypto / Handshake

* [ ]	初回未認証接続の信頼モデルを明確化
  * TOFU / Public Key Pinning / 外部認証の扱いを定義
  * EncryptedとAuthenticatedを区別
  * APIコメントには記載済み
* [x]	KDFを標準的な構成へ変更
  * HKDF-BLAKE2b相当、またはNoise Frameworkのkey scheduleを検討
  * 解決済み (2026/12/21): 旧Noise風チャネルの独自key scheduleはML-KEM-1024移行 (d5f7c50) で削除済み。現在のクラスタ転送は全交通鍵を標準TLS 1.3 key schedule (HKDF、RFC 5869 / RFC 8446 §2.2、TLS_AES_256_GCM_SHA384 = HKDF-SHA384、方向別鍵・トランスクリプトバインド) に委譲しており、アプリレベルKDFは設計上存在しない。ネゴシエートされたプロトコル/暗号スイートをセッション単位でフェイルクローズ検証するよう強化し、回帰テストを追加
* [x]	明示的なClient Finishedの追加
  * 相互認証完了の状態遷移を明確化
  * 解決済み (2026/12/21): Client FinishedはTLS 1.3のFinishedメッセージ (RFC 8446 §4.4.4) が提供する。相互認証はTLS層で強制され (SSL_VERIFY_FAIL_IF_NO_PEER_CERT + pin検証コールバック)、Helloが認証済み鍵とnode idをバインドしてからPeerを許可する状態遷移を文書化。改ざん・欠落・鍵不一致・平文フレームは全て拒否されることを回帰テストで検証
* [x]	secureWipe() をMonocypherの crypto_wipe() に統一（任意）
* [x]	Apple/BSD向け arc4random_buf の宣言ヘッダを明示
* [x]	Linux getrandom() の0バイト返却を処理
  * 0バイト返却時はエラーにし、ENOSYS時は未取得分を /dev/urandom で補う
* [x]	/dev/urandom のopen時に O_CLOEXEC を指定

P3 — CRC32C / SIMD

* [ ]	crc32cSse42() helper自体にもtarget attributeを付与
  * 現在はCMakeのTU単位のISA指定で実質的に回避済み
* [ ]	ARM CRCのbuild targetとruntime dispatchを分離
  * Generic ARMv8 buildでもCRC対応CPUの高速経路を利用可能にする
* [ ]	AVX512 / AVX2 / SSE4.2のベンチマーク比較
  * CPU世代・入力サイズ別に測定
  * 必要に応じてthreshold dispatchを導入

P3 — ERS / Memory Efficiency

* [ ]	Shard metadataをchecksum対象に含めるか検討
* [ ]	Encode時のpayload重複コピー削減
* [ ]	Recover時のvalueコピー削減
* [ ]	Unknown-error探索の追加的な計算量制限を検討

Completed

* [x]	NoiseInitiatorによるNodeIdentityのコピー廃止
* [x]	Identity seedファイルを作成時から0600に設定（POSIX）
* [x]	ランダムな一時seedファイル名とexclusive create
* [x]	MSVCでのISA別TUへの個別 /arch 指定
* [x]	ERSの最大シャード数を255に制限
* [x]	ERSのunknown-error探索を最大2シャードに制限

⸻

Original TODO: 2026/08/22
Last reviewed: 2026/12/21
Branch: SPECv5
Commit: 30b2d44
