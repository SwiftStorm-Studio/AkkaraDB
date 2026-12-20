# AI Handoff — P1 Socket: recv() == 0 を正常EOFとして扱う

作成日: 2026-12-20 (JST)
状態: **調査完了・実装未着手**（最終確認時点では作業ツリーはクリーン、CURRENT_ISSUE.md の該当項目は `[ ]` のまま）

## 1. 元のタスクと作業要件

`akkaradb-native/`（Gitリポジトリルート）内で、`CURRENT_ISSUE.md` の「P1 — Socket」項目を解決する:

- `recv() == 0` を connection reset ではなく正常EOFとして扱う

作業要件:
- タスクに直接関係する箇所のみ変更
- Windows と POSIX 両方を考慮
- 回帰テストを追加（必要に応じて）
- ビルドおよび関連テストを実行
- 解決したら `CURRENT_ISSUE.md` の該当項目を `[x]` に
- ブランチは `ai/qwen4/trial` のこと（**2026-12-20 確認済み: 正しい。作業開始時は再確認すること**）
- コミットは過去の慣習に従い title + description（例: `fix: enforce explicit API TLS authentication` + 箇条書き本文。`git log --oneline` 参照。作者 RiriFa <main@ririfa.net>）
- origin へ push、`gh` で **SPECv5 宛 Draft PR** 作成
- PR本文は英語（変更内容・実装方針・テスト結果・残存問題）
- 禁止: SPECv5 への直接push、force push、PRマージ
- 実行できなかったテストは正直に報告

## 2. 調査済みファイルと該当箇所

### 修正対象（現状は両方とも `n == 0` を connection_reset にマップ）
- `akkara/akkengine/src/platform/socket/SocketPosix.cpp`
  - `Socket::recvSome` は line 330 開始。**line 349**: `if (n == 0) { return std::make_error_code(std::errc::connection_reset); }` → **`return {};` に変更**
  - 直上の doc comment（line ~322-328）: `@return Empty error_code on success, would-block or a POSIX error otherwise.` → EOF semantics を追記
  - 参考: `wouldBlock()` は line 116（`std::errc::operation_would_block`）。EAGAIN/EWOULDBLOCK は would-block、EINTR は continue、EPIPE は broken_pipe（sendSome側）
- `akkara/akkengine/src/platform/socket/SocketWindows.cpp`
  - `Socket::recvSome` は line 300 開始。**line 320**: same change → **`return {};`**
  - line 325: `WSAECONNRESET || WSAECONNABORTED || WSAENOTCONN` → `connection_reset` のマッピングはそのまま維持（これが実際のRST用）
- `akkara/akkengine/include/akk/platform/socket/Socket.hpp`
  - line 24: クラスdoc「sendSome() and recvSome() never block; they report would-block via std::error_code.」
  - line 85: `recvSome` 宣言。doc: `@return std::error_code{} on success, operationWouldBlock if the socket would block.` → **「成功かつ outRecv == 0 は正常EOF（peerのorderly shutdown）」である旨を追記**
  - **注意**: `sendSome` のdocにも `@return std::error_code{} on success, operationWouldBlock if the socket would block.` と同一行がある。edit_file_tool はexact match必須なので、`@brief Receive up to @p size bytes without blocking.` を含む大きなブロックで一致させること

### テスト登録
- `cmake/AkkaraBenchmarksAndTests.cmake`
  - `AKKARADB_COMMON_TEST_TARGETS`（line 130〜）: 書式 `name|benchmarks/smoke/xxx.cpp`。`akkaradb_socket_eof_smoke_test|benchmarks/smoke/socket_eof_smoke_test.cpp` を追加
  - `AKKARADB_SMOKE_TEST_TARGETS`（line 370〜）: `akkaradb_socket_eof_smoke_test` を追加
  - Windows用 ws2_32 リンク: line 348-352 のパターンに倣う（`if (WIN32) target_link_libraries(...) PRIVATE ws2_32 endif ()`）。cluster_smoke_test 等が同様に raw Winsock を使うテストで明示リンクしている
  - line 212 の foreach は `AKKARADB_BUILD_TESTS` でガードされておらずターゲットは常時作成される。`add_test` 登録（line ~406 の `if (AKKARADB_BUILD_TESTS)` 内）と POST_BUILD のDLLコピー（WIN32 AND BUILD_SHARED_LIBS）はガード内
  - 既存の tls_config_smoke_test は line 5-10 で個別登録されているが、COMMON_TEST_TARGETS 経由の方式が主流なのでこちらに従う

### 新規テストファイル（未作成）
- `benchmarks/smoke/socket_eof_smoke_test.cpp`

## 3. 呼び出し元とEOF処理の確認結果

`platform::Socket::recvSome` の**外部利用者は benchmarks/api/api_server_smoke_test.cpp のみ**（grepで全体確認済み）:
- `benchmarks/api/api_server_smoke_test.cpp` line 87: `PlainTestStream::recv`（class PlainTestStream は line 79-105）
  - `transfer()` ラッパー: would-block なら1ms sleepでリトライ（5秒デッドライン）、**それ以外のエラーは `std::system_error` を throw**
  - 修正後: EOF が正常（0バイト）になるため throw されず 0 を返す。呼び出し側は既に 0 を処理済み:
    - line 139 `recvAll`: `count == 0` なら「unexpected TLS EOF」throw（フレーム途中で切断された場合の異常系として正しい）
    - line 300 `httpRequestOn`: `got == 0` で break（正常にEOF処理）
    - line 834, 1054, 1065, 1214 も同様に 0 を許容する構造
- `akkara/akkserver/include/akk/engine/server/ApiTransport.hpp` line 259 の `detail::recvSome` は **raw `::recv` を直接使う**ため `platform::Socket` の変更の影響を受けない（`HttpApiServer.cpp:507`, `TcpApiFrameReader.cpp:103` はこの raw 経路）。ここは変更不要・スコープ外
- `builds/` 配下に古いソースのコピー（cluster-pq-tls, query-stage-baseline, windows-pgo-default-check）があるがビルド生成物なので無視

## 4. 既存P0修正との整合性（確立済みパターン）

P0項目「BIOの recv() == 0 を正常EOFとして扱う」は完了済み。パターン:
- `akkara/akkengine/src/net/tls/TlsStream.cpp`
  - `bioRecv`（line ~232-251）: `n == 0` はそのまま `return n;`（0 through）。mbedtls が EOF として処理
  - `TlsStream::recv`（line 402-410）: `if (ret == 0 || ret == MBEDTLS_ERR_SSL_PEER_CLOSE_NOTIFY) { return 0; }` — **EOFは「成功＋0バイト」で報告し、例外にしない**
- したがって本タスク also「成功 + outRecv = 0」で.EOFを表現するのが既存設計と一致する。新しいエラーカテゴリや例外型は不要

## 5. 決定済みの実装方針

1. `SocketPosix.cpp` line 349: `if (n == 0) { return {}; }` + 直上doc comment更新
2. `SocketWindows.cpp` line 320: 同様
3. `Socket.hpp` recvSome doc: 成功時の outRecv==0 が正常EOFである旨明記
4. 新規回帰テスト `benchmarks/smoke/socket_eof_smoke_test.cpp`（下記§6）
5. `cmake/AkkaraBenchmarksAndTests.cmake` に登録（§2参照）
6. `CURRENT_ISSUE.md` の `* [ ]	recv() == 0 をconnection resetではなく正常EOFとして扱う` を `* [x]` に

**API表面は変更不要**（シグネチャ・既存のwould-block/エラーマッピングはそのまま）。

## 6. 回帰テストの実装方針（設計済み・未作成）

`benchmarks/smoke/socket_eof_smoke_test.cpp`。`platform::Socket` には listen/accept API が存在しないため、**テスト内	raw リスナー**を持つ。手本: `benchmarks/smoke/cluster_smoke_test.cpp` の `RaftTestSocket`（line 4275〜）:
- `#ifdef _WIN32`: `<winsock2.h>`（**windows.h より前に含める**）、`SOCKET`/`INVALID_SOCKET`/`closesocket`、`WSAStartup(MAKEWORD(2,2))` を関数内staticで一回だけ実行、`ws2tcpip.h`（inet_pton用）
- POSIX: `<sys/socket.h>`, `<arpa/inet.h>`, `<netinet/in.h>`, `<unistd.h>`、`close()`
- `socklen_t` は Windows にない → `#ifdef` で `int` と使い分ける（またはエイリアス）
- リスナー: `socket(AF_INET, SOCK_STREAM, IPPROTO_TCP)` → POSIXのみSO_REUSEADDR → bind 127.0.0.1:**port 0** → `getsockname` でポート番号取得 → listen。競合を避けるためポート0利用可
- 規約: ライセンスヘッダ、ファイルパスコメント行、anonymous namespace、`require()` ヘルパー（失敗時 `std::runtime_error` throw）、`main()` は try/catch + `fprintf(stderr, ...)` + 非0 return（手本: `benchmarks/smoke/memtable_lifecycle_smoke_test.cpp` の main）

### テストケース3つ
1. **testPeerCloseYieldsNormalEof**（本修正の核心）: リスナー作成 → サーバースレッドがacceptして**graceful close（FIN）** → クライアント（`platform::Socket::connect`）が recvSome を would-block でないまでポーリング → **成功 かつ outRecv == 0** を要求
2. **testPeerResetStillYieldsConnectionReset**（エラーマッピングの非回帰）: サーバがaccept後 `struct linger{1, 0}`（SO_LINGER、両プラットフォーム共通のstruct）を設定してclose → **決定論的なRST** → クライアントの recvSome が **`std::errc::connection_reset`** を返すことを要求
   - Windows: WSAECONNRESET → connection_reset（SocketWindows.cpp line 325）。POSIX: ECONNRESET → generic_category 経由で errc::connection_reset と等価
3. **testEofFollowsPendingData**: サーバがaccept後 raw `send` で "hello"（5バイト）を送ってgraceful close → クライアントは先に5バイト受信、次に成功+0バイト（EOF）读み取れることを要求。TCP上、データはFINより先に届くため決定論的

### ポーリングループ
- デッドライン5秒（api smoke test の `kSmokeIoTimeoutMs = 5000` に倣う）、1ms sleep间隔
- 比較は `error != std::errc::operation_would_block`（error_code == errc の operator== は generic_category で値比較。wouldBlock() は make_error_code(operation_would_block) を返すので一致）
- recvSome は non-blocking ソケットで動作（ヘッダdoc: 接続確立後 non-blocking）。EWOULDBLOCK/WSAEWOULDBLOCK → would-block

### 注意点
- テスト1でクライアントが何も送らないためサーバの受信バッファは空 → graceful close は確実にFINになる（RSTにならない）
- テスト2のSO_LINGER{1,0}は受信バッファが空でもRSTを送る（WSA/lingerの標準動作）ため決定論的
- AKKARADB_WARNINGS_AS_ERRORS=ON なので未使用変数等に注意（clang-cl /clang-cl は MSVC ではなく、foreach 内の `/WX-` は MSVC のみ対象）

## 7. ビルド環境とCMake構成

- 機械: Windows 11 (10.0.22631)、clang-cl は `C:/Program Files/LLVM/bin/clang-cl.exe`（PATH上になし、絶対パス指定済み）
- **既存ビルド**: `builds/debug/` — Ninja + clang-cl、Debug、`AKKARADB_BUILD_SHARED_LIBS=ON`、`AKKARADB_BUILD_TESTS=OFF`（!**要切替**）、`AKKARADB_BUILD_API_SERVERS=ON`、`AKKARADB_BUILD_JNI=ON`、`AKKARADB_WARNINGS_AS_ERRORS=ON`。`builds/debug/bin/` に既存exeあり
- テストを ctest で回すには `AKKARADB_BUILD_TESTS=ON` が必要。`builds/debug` を再構成する場合、**ユーザーの既存ビルドキャッシュを変更することになる**ので、新規ビルドディレクトリ（例: `builds/socket-eof-debug/`）を切る方が安全。CMakePresets.json あり（未詳細調査）
- 新テストのビルド: `cmake --build <build> --target akkaradb_socket_eof_smoke_test` → `builds/.../bin/akkaradb_socket_eof_smoke_test.exe` を直接実行
- 回帰確認として `akkaradb_api_server_smoke_test` もビルド・実行が望ましい（PlainTestStream 経由の recvSome を使う唯一の既存テスト）
- POSIX側（SocketPosix.cpp）のコンパイル検証は**このWindows機械では不可**。CMakeは SocketPosix.cpp を `#if !defined(_WIN32)` でガードしており Windows では空オブジェクトになる。POSIXビルドは未検証のままPRに明記する（正直報告要件）

## 8. 未確認事項と残作業

未確認:
- `CMakePresets.json` の内容（ビルドディレクトリ命名規則）— 未読
- akkengine 側に `platform::Socket` の単体テスト-existing があるか — 未发现（`find akkara -path "*test*"` は builds 除外で空）
- テスト2のRSTが両プラットフォームで確実に届くか（理論上決定論的だが実測が必要）
- PRベースの `SPECv5` ブランチの origin 上の存在（push 時に確認）

残作業（この順で）:
1. §5の修正3ファイル実装
2. 回帰テスト作成・CMake登録
3. ビルド構成（BUILD_TESTS=ON）→ ビルド → 新テスト実行 → api_server_smoke_test の回帰確認
4. `CURRENT_ISSUE.md` の該当項目を `[x]` に
5. 差分self-review（`git --no-pager diff`）
6. コミット（title + description、過去の慣習に従う: `fix: ...` 系。例に e21def1 参照）
7. `git push -u origin ai/qwen4/trial`（※ 作業ブランチが `ai/qwen4/trial` であること再確認。不同なら中断）
8. `gh pr create --draft --base SPECv5 --head ai/qwen4/trial`、本文英語（変更内容・実装方針・テスト結果・残存問題: POSIX未検証等）
9. 禁止事項再確認: SPECv5 直接push / force push / マージ しない

## 9. 参考情報

- 過去コミット例（title:description 形式）: `e21def1 fix: enforce explicit API TLS authentication`、`1ea9b73 fix: avoid waiting on disconnected STRIPE shard holders`
- CURRENT_ISSUE.md の該当行: P1 — Socket 節の `* [ ]	recv() == 0 をconnection resetではなく正常EOFとして扱う`（タブ区切り注意。P1には他2項目「TCP connect timeout」「Winsock errorマッピング改善」があり、**それらは本タスクのスコープ外なので変更しない**）
- 本handoffファイル `AI_HANDOFF.md` は一時的なもの。コミットに含めるか整理するかは作業時に判断（含めない方が無難なら .gitignore 確認 or コミットから除外）