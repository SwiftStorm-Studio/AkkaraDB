# AkkaraDB Native AOT Query — Improvement Plan

## 0. 基本方針

現在のNative AOT Queryアーキテクチャを基盤として、クエリシステムを段階的に改善すること。

AkkaraDBのクエリ言語は、独自DSLではなく、Language-NativeなC++ Lambda Expressionである。

```cpp
table.query([threshold](const User& user) {
    return std::ranges::any_of(
        user.scores
            | std::views::filter([](int s) {
                return s > 0;
            }),
        [threshold](int s) {
            return s >= threshold;
        }
    );
});
```

このようなコードを、専用の式型、Proxy API、Opcode登録、独自クエリ構文を必要とせず利用できることを重視する。

### 設計原則

- C++の型システムと演算セマンティクスを維持する。
- C++標準ライブラリを可能な限り直接利用する。
- クエリ評価をAOTコンパイルする。
- 実行時のクエリ解析・命令ディスパッチを最小化する。
- コンパイル時に解決可能な処理は可能な限りコンパイル時に行う。
- 実行時キャプチャ、乱数から生成した検索条件、動的な検索パラメータを引き続きサポートする。
- BinPackから必要なデータのみ読み取る。
- 最適化できない場合も正当なC++セマンティクスを維持する。
- 旧C++ Query VM、独自Opcode、Muなどを再導入しない。
- JNIの既存Bytecode経路は、互換性や別途の移行計画を考慮せず削除しない。
- 性能改善のために正当性、MVCC、Snapshot Isolation、例外安全性を犠牲にしない。

全項目を一度に実装せず、各Phaseでテストとベンチマークを実施すること。

---

# Phase 1 — Semantic Correctness

**実装済み**

Priority: P0

## 1.1 C++セマンティクスの完全性

Pluginによる書き換え前後で、クエリの評価結果が一致することを保証する。

特に以下を検証する。

- 整数型の昇格
- 符号付き・符号なし整数の比較
- 64bit整数の精度
- 浮動小数点演算
- NaN、Infinity、負のゼロ
- オーバーロード解決
- 暗黙的型変換
- 短絡評価
- 評価順序
- const修飾
- 参照とオブジェクトの生存期間
- ラムダキャプチャ
- ネストされたラムダ式
- Generic Lambda
- ユーザー定義演算子
- ユーザー定義関数
- 例外の伝播

通常のC++として評価した結果と、AOT Raw、AOT Decoded、Indexed Queryの結果を比較するDifferential Testを追加する。

ただし、C++自体が未定義動作となる式は正当性保証の対象としない。

## 1.2 AST Validationの強化

現在のPredicateValidationを詳細に監査し、読み取り専用と判断する条件を明確化する。

以下の操作を誤って許可しないこと。

- 外部変数への書き込み
- mutable lambdaによる状態変更
- mutable memberの変更
- グローバル状態の変更
- const_castを利用した変更
- volatileアクセス
- 未検証の間接関数呼び出し
- 副作用を持つユーザー定義演算子
- 副作用を持つ変換コンストラクタ
- 副作用を持つデストラクタ
- 副作用を持つComparatorやAllocator
- I/O
- Atomic操作
- 未検証のVirtual Dispatch

単にconst関数であることを、副作用が存在しない根拠としてはならない。

関数定義を解析可能な場合は、Call Graphを再帰的に検証する。

再帰呼び出しや解析不能な処理については、保守的に拒否する。

## 1.3 Effect Analysis

読み取り専用であることと、例外を発生させないこと、決定的であることは別の性質である。

必要に応じて以下の情報を内部的に管理する。

- ReadOnly
- MayThrow
- MayObserveExternalState
- Deterministic
- RequiresDecodedEntity
- RawEligible

名称やデータ構造は既存実装との整合性を考慮して決定してよい。

これらの情報を、インデックス選択、条件の並べ替え、評価省略、並列化などの安全性判定に使用する。

汎用的な独自式IRやVMを再構築する必要はない。

## 1.4 インデックス最適化と例外セマンティクス

以下の2つのクエリは同一に扱えない。

```cpp
return user.id == target
    && user.optional.value() > 0;
```

```cpp
return user.optional.value() > 0
    && user.id == target;
```

後者では、idによる候補の絞り込みを先行させることで、本来発生する例外を消してしまう可能性がある。

現在のleading guard解析を維持・強化し、以下を保証する。

- 安全性を証明できない条件の並べ替えを行わない。
- 例外を発生させ得る先行条件を無視しない。
- 複数のwhere間でも同様の制約を維持する。
- 参照キャプチャによる動的な値を、古いインデックス境界として保持しない。
- 候補レコードに対するResidual Predicateの評価を原則維持する。

---

# Phase 2 — BinPack Native Evaluation

**実装済み**

Priority: P1

## 2.1 フィールド単位のRaw Evaluation

現在のRawRecord、LazyField、cachedFieldを基盤として、不要なEntityのデコードをさらに削減する。

以下の評価経路を区別する。

- Direct Binary Read
- Borrowed View
- Lazy Element Decode
- Materialized Field
- Fully Decoded Entity

最も低コストで、かつ元のC++セマンティクスを維持できる経路を選択する。

## 2.2 Scalar Direct Evaluation

以下の型について、可能な限りBinPackから直接値を読み取る。

- bool
- signed / unsigned integers
- float
- double
- enum

Endianness、Alignment、Object Lifetime、境界チェックに注意する。

固定長のバイナリ表現であっても、無条件なreinterpret_castによるアクセスは行わないこと。

## 2.3 String Evaluation

現在のchecked string viewによる最適化を拡張する。

対象候補：

- size
- length
- empty
- starts_with
- ends_with
- find
- rfind
- contains
- compare
- operator==
- operator!=
- 順序比較
- substrに相当する内部Borrowed View操作

元のstd::stringのオーバーロード、戻り値、例外条件、寿命などと一致する場合に限って最適化する。

公開クエリAPIに独自String型を要求しない。

std::string_viewで代替できない場合は、通常のTypeAdapterを用いたデコードへフォールバックする。

## 2.4 BinPack-backed Lazy Range

現状、以下のクエリはscoresフィールド自体をstd::vectorとして実体化する。

```cpp
std::ranges::any_of(user.scores, predicate)
```

この処理を、可能な場合にはvector全体を生成せず評価できるようにする。

概念的には以下の内部機構を検討する。

```cpp
BinPackRangeView<T>
BinPackIterator<T>
```

要求事項：

- C++20/23 Rangesとの互換性
- 要素単位の遅延デコード
- 不要なメモリアロケーションの排除
- 短絡評価
- take / dropなどによる読み取り範囲の制限
- 固定長要素への効率的なアクセス
- Iteratorと元データの生存期間管理
- 不正なBinPackデータの検出

優先的に対応する型：

- std::vector of arithmetic types
- std::array
- std::vector of enum
- 固定長要素を持つコンテナ

その後、可変長要素を持つvector、string、nested containersなどへ拡張する。

Raw Rangeへの置換がConcepts、Overload Resolution、Iterator Category、コールバックの引数型、参照の同一性などを変更する場合は適用しない。

元の型を保持した評価が必要な場合は、通常のフィールド実体化を使用する。

## 2.5 Range Pipeline Fusion

以下のようなクエリについて、不要な中間オブジェクトを生成しない評価経路を実現する。

```cpp
return std::ranges::any_of(
    user.scores
        | std::views::filter([](int s) {
            return s > 0;
        })
        | std::views::transform([](int s) {
            return s * 2;
        }),
    [threshold](int s) {
        return s >= threshold;
    }
);
```

最終的には、必要に応じて以下に相当する処理へ最適化されることを目指す。

```cpp
for (auto s : rawScores) {
    if (s > 0 && s * 2 >= threshold) {
        return true;
    }
}
return false;
```

ただし、まずはBinPack-backed Rangeと標準Rangesを組み合わせ、C++コンパイラによるインライン化と最適化を利用する。

専用のPipeline Compilerを実装する前に、生成された機械語とベンチマークを確認すること。

## 2.6 Nested Field Access

現在Decoded EvaluationとなるネストされたEntityアクセスについて、Raw Evaluationを段階的に実装する。

```cpp
return user.address.city == "Tokyo"
    && user.settings.notifications.enabled;
```

BinPackのネストされたAggregate Offset Tableを辿り、必要な最終フィールドのみ読み取る。

以下も検討する。

- nested aggregate
- std::pair
- std::tuple
- std::optional
- std::array
- nested container

既存のBinPackフォーマットを優先し、フォーマット変更が必要な場合は互換性と移行方法を明示する。

## 2.7 Raw / Decoded Cache Sharing

現在のフィールドキャッシュとDecoded Entityキャッシュの相互運用を改善する。

Raw PredicateとDecoded Predicateが同じクエリに存在する場合、可能な範囲で重複デコードを削減する。

ただし、部分的にデコードしたデータからEntityを再構築することで、カスタムTypeAdapterやRef Bindingのセマンティクスが変化しないよう注意する。

---

# Phase 3 — C++ Standard Library Coverage

**実装済み**

Priority: P1

## 3.1 標準ライブラリ対応範囲の拡張

独自Opcodeとして実装するのではなく、検証済みの標準ライブラリ呼び出しとして対応する。

対応候補：

### Algorithms

- std::ranges::all_of
- std::ranges::any_of
- std::ranges::none_of
- std::ranges::find
- std::ranges::find_if
- std::ranges::count
- std::ranges::count_if
- std::ranges::min
- std::ranges::max
- std::ranges::min_element
- std::ranges::max_element
- std::ranges::equal
- std::ranges::contains
- std::ranges::fold_left
- std::accumulate

### Views

- filter
- transform
- take
- take_while
- drop
- drop_while
- reverse
- elements
- keys
- values
- join
- enumerate
- zip
- chunk
- slide
- split

### Standard Types

- std::string
- std::string_view
- std::vector
- std::array
- std::span
- std::optional
- std::variant
- std::pair
- std::tuple
- std::map
- std::unordered_map
- std::set
- std::unordered_set

### Mathematical Operations

- std::abs
- std::min
- std::max
- std::clamp
- std::sqrt
- std::pow
- std::log
- std::exp
- std::floor
- std::ceil
- std::round
- std::isnan
- std::isinf
- std::isfinite

既存の対応済み処理を重複実装しないこと。

また、標準ライブラリのバージョン、Feature Test Macro、C++23対応状況を考慮する。

名前が一致することだけを許可条件にせず、解決された関数、実際のオーバーロード、テンプレート引数、コールバックなどを検証する。

## 3.2 User-defined Functions

ユーザー定義関数の利用をより自然にする。

```cpp
constexpr bool isEligible(int score, int threshold) {
    return std::clamp(score, 0, 100) >= threshold;
}

table.query([threshold](const User& user) {
    return std::ranges::any_of(
        user.scores,
        [threshold](int s) {
            return isEligible(s, threshold);
        }
    );
});
```

関数定義を解析可能であり、安全性を証明できる場合は通常のC++関数として呼び出す。

専用登録マクロは要求しない。

以下を段階的に検討する。

- constexpr functions
- Function Templates
- Generic Callables
- Function Objects
- const member functions
- static member functions
- Projection Callbacks
- Comparator Callbacks
- 安全なユーザー定義演算子

## 3.3 Lambda Body Support

現在のsingle-return expression制約を、安全性を維持しながら緩和する。

```cpp
table.query([](const User& user) {
    const auto average = calculateAverage(user.scores);

    if (user.scores.empty()) {
        return false;
    }

    return average >= 80;
});
```

優先的に対応する構文：

- 初期化済みconstローカル変数
- if / else
- if constexpr
- 複数のreturn
- Structured Binding
- 安全なスコープ内計算

初期化済みの算術ローカル変数は、そのスコープ内で直接更新できる。
range-based for は、イテレータ演算を検証できる const の `std::vector` と `std::array` に対応する。

ただし、最初から任意のC++コードを許可しようとしない。

## 3.4 Diagnostics

Pluginが拒否した理由や、Raw Evaluationへ変換できなかった理由を明示する。

例：

```text
AkkaraDB Query:
  Predicate accepted.
  Evaluation mode: decoded
  Reason: nested entity field requires materialization.
```

```text
AkkaraDB Query Error:
  Call to updateState() cannot be proven read-only.
```

Compile-time errorとOptimization Remarkを区別する。

最適化できないだけの正当なクエリを、不必要にコンパイルエラーとしないこと。

---

# Phase 4 — Query Planner and Optimizer

**実装済み（ローカル Native）**

Priority: P1

## 4.1 Access Path Selection

既存のIndexAccess、QueryStatistics、QueryIndexReaderを基盤として改善する。

以下のAccess Pathを統一的に評価する。

- Full Table Scan
- Primary Key Lookup
- Primary Key Range Scan
- Secondary Index Lookup
- Secondary Index Range Scan
- Prefix Index Scan
- Index Union
- Index Intersection
- Covering Index Scan

ローカル Native では上記の経路を同じプランナーで選択する。実行時に索引のカバレッジと読み取り時点を検証し、キー予算を超えた場合は同じ読み取り時点で行スキャンに切り替える。

## 4.2 Compound Predicate Optimization

```cpp
return user.age >= minAge
    && user.age <= maxAge
    && user.active;
```

同一フィールドに対する複数の境界条件を、安全に統合する。

また、以下を検討する。

- 矛盾する条件からのEmpty Result推論
- 同一Indexに対するRange Intersection
- OR条件のIndex Union
- 複数IndexのIntersection
- 重複Primary Keyの排除
- 複合インデックス
- 残余条件の評価

例外、評価順序、参照キャプチャのセマンティクスを維持すること。

連続する `where()` の全条件を同じ索引の境界で保証できる場合は、`primaryKeys()`・`count()`・`any()` と、索引内に収まる射影をカバーできる。

## 4.3 Cost-Based Optimization

現在のサンプルベース統計を拡張する。

収集候補：

- Row Count
- Distinct Value Count
- Value Distribution
- Histogram
- Null / Optional Distribution
- Index Selectivity
- Average Row Size
- Average Field Size
- Key Lookup Cost
- Sequential Scan Cost
- SST / MemTableの分布
- 推定デコードコスト

Cost Modelでは、候補件数だけでなく、Primary Keyによる再取得やランダムアクセス、並べ替え、メモリ使用量も考慮する。

Indexが存在することを理由に、常にIndexを選択してはならない。

統計の欠落や陳腐化は性能にのみ影響し、クエリ結果の正当性には影響しないこと。

サンプルは主キーと各索引の件数・キーサイズ、行サイズ、索引値の種類数・頻度・平均サイズを保持する。`OR` の各枝と統合後の経路も比較し、一部の索引に統計がなくても他の推定値を使う。

## 4.4 Collection-aware Index

長期的には以下のクエリに対するIndex利用を検討する。

```cpp
return std::ranges::any_of(
    user.scores,
    [threshold](int s) {
        return s >= threshold;
    }
);
```

候補：

- Multi-valued Index
- Collection Element Index
- Inverted Index
- Expression Index

例えばscoresの各要素をインデックス化し、候補となるUserを取得する。

任意のLambda ExpressionからIndex条件を抽出できると仮定せず、安全に解析可能なパターンから対応する。

現在の対象は、登録したコレクション要素またはその直接メンバーに対する明示的な等値検索と、安全な `any_of`・`contains`・`find` の自動抽出。

## 4.5 Explain and Explain Analyze

既存のexplain()を拡張する。

表示項目：

- Access Path
- Selected Index
- Index Bounds
- Predicate Evaluation Mode
- Residual Predicate
- Estimated Candidates
- Estimated Cost
- Statistics Availability
- Snapshot Mode
- Key Buffer Budget
- Fallback Reason

実行を伴うexplainAnalyze()も検討する。

実測項目：

- Actual Candidates
- Matched Rows
- Raw Field Reads
- Materialized Fields
- Fully Decoded Rows
- Cache Hits / Misses
- Index Lookups
- Bytes Read
- Allocated Bytes
- Execution Time

通常のクエリ実行では、Instrumentationによる追加コストを可能な限り発生させないこと。

---

# Phase 5 — Query Composition and Relational Operations

**実装済み（Native）**

Priority: P2

Native のインライン射影は、同じ索引で取得できるフィールドと主キーの `std::pair`・`std::tuple` をカバーできる。
ローカルで昇順と同値行の順序を保証できる場合は索引順を利用できる。二次索引順は取得件数またはバッファ予算の指定があるときに検討し、降順やカスタム比較ではヒープまたは全件ソートを使う。
ソート・グループ化・重複排除のバイト予算と実行時の整列方式は、[Native C++ Queries の実装仕様](SPEC.md#183-native-c-queries)を参照。

以下のAPI例は設計候補であり、既存APIとの整合性を検討してから確定すること。

## 5.1 Projection

必要なフィールドのみ返すクエリを実装する。

```cpp
table.query([](const User& user) {
    return user.active;
}).select([](const User& user) {
    return std::pair{user.id, user.name};
});
```

ProjectionでもClang PluginによるRaw Field Accessを利用する。

不要なEntityの完全デコードを避ける。

可能であればCovering Indexのみを用いて結果を生成する。

## 5.2 Aggregation

以下の操作を検討する。

- count
- sum
- min
- max
- average
- reduce
- distinct

例：

```cpp
table.query([](const User& user) {
    return user.active;
}).sum([](const User& user) {
    return user.balance;
});
```

中間Entity Collectionを構築せず、可能な限りStreaming Aggregationを行う。

## 5.3 Grouping and Ordering

以下の操作を段階的に実装する。

- groupBy
- orderBy
- thenBy
- distinct
- offset
- limit
- topK

可能な場合は既存Indexの順序を活用する。

全件ソートが不要な場合は、Top-K Heapなどを使用する。

メモリ予算と大量データ処理を考慮する。

## 5.4 Query Pipeline Optimization

```cpp
table.query(predicate)
    .where(otherPredicate)
    .select(projection)
    .limit(100);
```

各ステージを独立した中間コンテナとして実体化するのではなく、一つのStreaming Execution Pipelineとして実行する。

以下を検討する。

- Predicate Fusion
- Projection Pushdown
- Limit Pushdown
- Index Pushdown
- Aggregation Pushdown
- Early Termination

ただし、演算の順序を変更すると結果や例外が変化する場合は最適化しない。

既存のTyped Query Viewと明示的Type Erasureの両方を維持する。

---

# Phase 6 — JOIN and Ref-aware Query

**実装済み（ローカル JOIN・Ref）**

Priority: P2

## 6.1 Native Lambda JOIN

旧Query実装に存在したJOIN機能を、Native AOT方式に適合する形で再設計する。

```cpp
users.join(
    orders,
    [](const User& user, const Order& order) {
        return user.id == order.userId;
    }
).where([](const User& user, const Order& order) {
    return user.active && order.price >= 1000;
});
```

JOIN PredicateもC++ Lambda Expressionとして記述する。

## 6.2 JOIN Algorithms

以下を段階的に実装・検討する。

- Nested Loop Join
- Index Nested Loop Join
- Hash Join
- Sort Merge Join

最初にIndex Nested Loop Joinを優先する。

JOIN条件をASTから解析し、等値比較やIndex利用可能な条件を抽出する。

一般的なJOIN Predicateは、ネイティブAOTによるResidual Evaluationとして扱う。

複数EntityへのLazy Field Accessをサポートする。

## 6.3 Ref-aware Evaluation

以下のような自然なC++アクセスをクエリとして扱う。

```cpp
posts.query([](const Post& post) {
    return post.author->name == "Alice";
});
```

最適化対象：

- Lazy Ref Resolution
- 重複参照先のキャッシュ
- Batch Lookup
- Index-assisted Resolution
- N+1 Queryの削減
- 必要フィールドのみの取得

ローカルフィールドアクセスと、別テーブルへのアクセスを明確に区別する。

## 6.4 Snapshot Consistency

JOINおよびRef Resolutionでは、複数テーブルにまたがる読み取りの整合性を保証する。

- 同一論理Snapshot
- MVCC Visibility
- Concurrent Update
- Deleted Reference
- Transactional Visibility

既存ストレージエンジンの整合性モデルを調査し、その範囲を超える保証を暗黙的に追加しない。

---

# Phase 7 — Distributed Native AOT Query

**実装済み（組み込みプッシュダウンと明示登録型の分散モジュール）**

Priority: P3

実装済みの範囲は、主キー境界によるキー取得、昇順主キーの Top-K、分散索引テーブルでの二次索引等値・整数範囲、および等値の索引項目だけで完結するキー取得・射影。`count()` は主キーまたは二次索引の境界で条件全体が確定するときにオーナーで集計する。二次索引では公開マーカーと集計範囲を同じグローバル読み取り時点で確認する。

主キー範囲だけで条件が確定する場合、AOT で選択フィールドが分かる単一フィールド射影と `std::pair`・`std::tuple` 射影は、オーナーで BinPack の必要なフィールドだけを残して返す。主キー以外の単一の固定幅整数フィールドに対する、入力にオフセットや件数制限がない `min(selector)`・`max(selector)` は、オーナーごとの部分結果をコーディネーターで統合する。旧オーナーには従来の行取得で再要求する。

計算を伴うフィルターと射影、部分集約、任意の比較関数による分散 Top-K、オーナー側の内部 JOIN には、各ノードに静的リンクして登録したモジュールを使う。`GLOBAL_SNAPSHOT` が必要。通常のクエリでオーナーに移せない残余条件はコーディネーターで評価する。

## 7.1 基本方針

Native AOT Queryは、そのままでは異なるプロセスや異なるマシンへLambdaや関数ポインタを転送できない。

そのため、ローカルAOT実行と分散クエリ実行を区別する。

旧Query VMをそのまま再導入することは避ける。

## 7.2 Distributed Pushdown

最初に、安全にシリアライズ可能な実行情報のみRemote Nodeへ転送する。

- Primary Key Bounds
- Secondary Index Bounds
- Projection Fields
- Partition Restrictions
- 安全なLimit
- 対応可能なPartial Aggregation

Node側で候補データを絞り込み、残りのAOT PredicateをCoordinatorで評価する。

すべての候補Entityを転送する必要がない構成を目指す。

## 7.3 Precompiled Query Deployment

管理者が検証したモジュールをノードのプログラムに組み込み、各オーナーで対象テーブルの `installQueryModule<Module>()` を呼ぶ。登録はエンジン単位で、再起動後に再登録する。呼び出し例とモジュールの契約は [SPEC.md](SPEC.md#precompiled-query-modules) を参照。

必要な管理情報：

- Query Identifier
- Module Version
- ABI Version
- Schema Fingerprint
- Target Architecture
- Compiler Compatibility
- Capture Serialization
- Capability Information

Query Moduleは管理者が信頼・検証したものに限定する。

任意のクライアントが送信したネイティブコードを、DBプロセス内で無条件に実行する仕組みは実装しない。

## 7.4 Distributed Execution

- Shard-local Filtering
- Shard-local Projection
- Partial Aggregation
- Ordered Merge
- Distributed Top-K
- Distributed JOIN
- Query Cancellation
- Resource Budget
- Backpressure
- Snapshot Consistency

分散環境でのlimitやaggregationは、全体結果のセマンティクスを維持できる場合に限りPushdownする。

既存のCluster Query SpoolやQuery Delivery経路を活用し、不要な再実装を避ける。

`distributedQuery<Module>()` は `map` で採用した行だけを出力する。`merge` は分割と結合順で意味が変わらない集約に使う。`before` と `topK` の組み合わせでは、同順位を主キー順で解決する。`distributedJoin<Module>()` は同一の読み取り時点で右表を取得し、各左オーナーに一括配布して照合する。右表は引数と合わせてバッファ予算と転送上限に収まる必要がある。超過時にはエラーにする。

---

# Phase 8 — Compiler and Build Optimization

Priority: P3

## 8.1 Compile-time / Runtime Separation

**実装済み（Native AOT）**

以下をコンパイル時に解決可能な情報として扱う。

- Entity Type
- Field Index
- Field Type
- Predicate Structure
- Supported Operations
- Static Index Candidate
- Evaluation Strategy

以下は実行時情報として維持する。

- Captured Runtime Values
- Index Availability
- Table Statistics
- Snapshot
- Query Cost
- Data Distribution

実行時に変化する情報を無理にconstexpr化しない。

Clang Plugin は、Entity 型、フィールドの型と位置、演算の可否、短絡評価を含む述語構造を、型付きの C++ 評価コードに反映する。安全に抽出できる索引候補は、フィールド、比較演算、OR のグループ、コレクションの量化範囲、述語全体を省略できるかの判定を型に持つ。BinPack アダプタに応じた Raw／Decoded の選択もテンプレートのインスタンス化時に行う。

クエリの作成時に、キャプチャした値とテーブルハンドルの登録済み索引から検索境界を作る。実行計画の選択時には、索引のカバレッジ、統計と分布、コストを評価する。読み取り時点は走査ごとに取得する。参照キャプチャは C++ の参照セマンティクスに従って評価する。

## 8.2 Generated Code Optimization

現在のSource-to-Source Rewrite方式を維持する。

以下を調査・改善する。

- 不要なLazyField Wrapper
- 重複したField Declaration
- 不要なCapture Copy
- Callable Allocation
- 不要なType Erasure
- Indirect Function Call
- Template Instantiation量
- Binary Size

LLVM IR Rewriteへ移行すること自体を目的としない。

現行方式で十分に最適化できる場合は、そのまま維持する。

## 8.3 Build Pipeline

現在のClang PluginとRewrite Build Pipelineを改善する。

- Incremental Rewrite
- Changed Translation Unit Detection
- Header Dependency Tracking
- Rewrite Result Cache
- Compile Command Integration
- Diagnostic Location Mapping
- Deterministic Code Generation
- Generated Source Inspection

元のSource Treeを破壊しないこと。

Pluginを利用しない場合の既存Decoded Query経路も維持する。

---

# Phase 9 — Testing and Benchmarking

Priority: P0 / Continuous

このPhaseは最後に行うのではなく、全Phaseと並行して実施する。

## 9.1 Differential Testing

同一のPredicateを以下の経路で評価し、結果を比較する。

1. 通常のC++による評価
2. Decoded Query
3. AOT Raw Query
4. Indexed AOT Query
5. Typed Query Pipeline
6. Type-erased Query Pipeline

比較対象：

- 結果件数
- Primary Key集合
- 結果順序
- 戻り値
- 例外
- 短絡評価
- Snapshot Visibility

## 9.2 Property-based Testing

ランダムなデータ、キャプチャ値、境界値、コンテナサイズを利用する。

重点項目：

- Integer Limits
- Mixed Signedness
- Floating-point Edge Cases
- Empty Containers
- Optional
- Nested Containers
- String with Embedded Null
- Reference Capture
- Multiple where Calls
- Concurrent Index Update
- Invalid BinPack Data
- Query View Lifetime

Clang Pluginの正例・負例テストを拡張する。

## 9.3 Benchmark Scenarios

既存のakkaradb_aot_query_benchmark.cppを基盤として、以下を追加する。

### Evaluation

- Decoded Evaluation
- Raw Scalar Evaluation
- Borrowed String Evaluation
- Materialized Vector Evaluation
- BinPack-backed Lazy Range
- Nested Field Evaluation
- User-defined Function Evaluation
- Ranges Pipeline

### Access Paths

- Full Scan
- Primary Lookup
- Secondary Lookup
- Range Scan
- Index Union
- Index Intersection

### Pipeline

- Single Predicate
- Multiple Predicates
- Typed Fusion
- Type Erasure
- Projection
- Aggregation
- JOIN

### Storage

- MemTable
- SST
- Mixed MemTable / SST
- Warm Cache
- Cold Cache
- Concurrent Writes

データ件数、フィールドサイズ、Selectivity、Range内の一致位置などを変化させる。

## 9.4 Benchmark Validity

現在のBenchmarkにおいて、decoded比較用のLambdaがRewrite Build時にAOTへ変換される可能性がないか確認する。

各Benchmarkが意図した評価経路を使用していることをexplain()などで検証する。

また、以下を分けて計測する。

- Query Construction Time
- Query Planning Time
- Query Execution Time
- Predicate Evaluation Time
- Result Materialization Time

指標：

- ns / candidate
- ns / matched row
- rows / second
- queries / second
- p50 / p95 / p99
- allocation count
- allocated bytes
- decoded bytes
- compile time
- binary size

## 9.5 Performance Goals

特定の高速化倍率を根拠なく設定しない。

まず現行コミットをBaselineとして測定する。

その後、各最適化によって以下が改善されたことを確認する。

- 不要なEntity Decodeの削減
- Field Decode回数の削減
- Allocationの削減
- Candidate Scan数の削減
- Index Lookup数の削減
- Native Predicateの評価コスト削減

性能劣化が発生した場合は、その理由とTrade-offを明示する。

---

# Implementation Priority

以下の順序を推奨する。

## Stage 1

- 現行PluginのSemantic Audit
- Differential Testing
- Benchmark経路の検証
- Predicate Diagnostics
- Effect Analysis

## Stage 2

- Scalar / String Raw Evaluationの強化
- BinPack-backed Lazy Range
- Collection Element Evaluation
- Nested Field Evaluation

## Stage 3

- Standard Library Coverageの拡張
- User-defined Function対応の強化
- Lambda Body制約の緩和
- Cost-based Query Plannerの改善

## Stage 4

- Projection
- Aggregation
- Ordering
- Grouping
- Query Pipeline Optimization

## Stage 5

- Native AOT JOIN
- Ref-aware Query
- Multi-table Snapshot Consistency

## Stage 6

- Distributed Pushdown
- Distributed Aggregation
- Precompiled Query Deploymentの検討

---

# Implementation Requirements

実装開始前に、現在のSPECv5ブランチを確認すること。

主な対象ファイル：

- akkara/akkquery-clang-plugin/src/AkkaraQueryPlugin.cpp
- akkara/akkaradb/include/akkaradb/AkkQuery.hpp
- akkara/akkaradb/include/akkaradb/detail/query/AotQueryView.hpp
- akkara/akkaradb/include/akkaradb/detail/query/IndexAccess.hpp
- akkara/akkengine/include/akk/engine/detail/QueryIndexReader.hpp
- akkara/akkquery-clang-plugin/tests/
- benchmarks/smoke/aot_query_smoke_test.cpp
- benchmarks/throughput/akkaradb_aot_query_benchmark.cpp
- cmake/AkkaraQueryRewriteBuild.cmake

既存実装で対応済みの項目は再実装せず、必要な拡張と検証のみ行う。

各Stageについて以下を報告すること。

- 実装内容
- 変更ファイル
- 設計上の判断
- 対応したC++構文と標準ライブラリ機能
- 未対応事項
- Raw Evaluationの適用条件
- Fallback条件
- テスト結果
- Benchmark結果
- 既知の制約

旧VMと比較する必要がある場合は、AOT化直前のコミットfe64728を参照する。

現行AOT実装の基準コミットはfe319677とする。

# Final Objective

AkkaraDBを、C++に似た独自クエリ言語を持つDBではなく、C++そのものをクエリ言語として利用するNative AOT Databaseへ発展させる。

開発者が通常のC++で記述した処理を、可能な限りそのまま利用しながら、DB固有の最適化を透過的に適用する。

クエリの表現力、実行性能、型安全性、正当性を同時に追求すること。
