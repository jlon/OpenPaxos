# 贡献与发布

## 本地门禁

四条都要过，CI 跑的是同样的命令：

```text
cargo fmt --all --check
cargo clippy --workspace --all-targets
cargo test --workspace
cargo doc --workspace --no-deps
```

另外两条不常跑但必须能过：

```text
cargo test --workspace --doc                                        # 文档里的代码要能编译
cargo test -p openpaxos-testing --release --test sim -- --ignored    # 10k 种子回归，约 7 秒
cargo doc -p openpaxos --features testing --no-deps                  # feature 门控的文档
```

`RUSTFLAGS=-D warnings` 是本项目的基线：警告即失败。为了让这条成立，代码里不写 `#[allow]` 兜底——除非有**必须成块存在**的理由，且理由写在 `#[allow]` 上一行（例：`openpaxos-types/src/message.rs` 手写的 `PartialEq`，因为 `#[derive]` 会加上 `C: PartialEq` 的过宽 bound）。

## 引擎必须保持纯净

`openpaxos-engine` 只依赖 `openpaxos-types`。这条由 CI 的 `engine-is-pure` job 用 `cargo tree` 强制：

```text
cargo tree -p openpaxos-engine --edges normal --prefix none
```

加任何依赖（包括 `tokio`、`serde`、`tracing`）都会让这个 job 失败。理由：引擎的 74 个测试全是同步的，整个协议因此可以被穷举和确定性重放；一旦它能 `await`，它就会开始需要 runtime，测试就得跑在 tokio 上，模拟器的价值随之消失。

## 发布顺序是硬约束

`cargo package` 会拿 path 依赖上的 `version` 去 crates.io 找**已发布**的版本。所以未发布的依赖会让打包直接失败：

```text
error: no matching package named `openpaxos-types` found
location searched: crates.io index
```

因此只能按依赖顺序逐个发布，且每个都要等上一步在 crates.io 可见（通常 1–2 分钟）：

```text
1. openpaxos-types
2. openpaxos-engine      # 只依赖 types
3. openpaxos-core        # 依赖 types
4. openpaxos-memstore    # 依赖 types
5. openpaxos-runtime     # 依赖 types + core + engine
6. openpaxos-testing     # 依赖 types + memstore
7. openpaxos             # 门面：依赖 types + engine + core + runtime
```

`examples/kv-mem` 是 `publish = false`（它是个 binary 示例，不是库）。

发布前先在临时目录验一遍使用者视角：

```text
cargo new /tmp/opx-user && cd /tmp/opx-user
cargo add openpaxos
```

能编译、能跑通 README 里那段「三十秒上手」，才算可以发布。这个检查抓过两个真实缺陷：宏不接受 `///` 文档注释（`error: no rules expected #`），以及 `ClientWriteError` 没实现 `Error`（外部代码无法用 `?` 传播）。

## 改文档里的类型形状

先改 `docs/evidence/type_skeleton.rs`，`cargo test` 过，再改文档。反过来做会得到一份「看起来对、编译不过」的设计——这个项目在 M0 阶段正是被编译器抓出了三处 bound 写错。

## 提交信息

一句话说清「改了什么 + 为什么」，不写「update file」。涉及语义变化的提交必须同时更新 `docs/` 里对应的小节，并在 `docs/DESIGN.md` §10 追加一条 R 编号记录实现期发现。

## 许可证文件

各可发布 crate 根目录都有指向仓库根的符号链接：`<crate>/LICENSE -> ../LICENSE`（`stores/*` 下为 `../../LICENSE`）。

`cargo package` 只收集 crate 目录内的文件，靠符号链接把仓库根的 MIT 全文带进 `.crate` 包（打包工具会解引用为真实文件）。不要把它们改成独立副本。
