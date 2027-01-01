# velot

`velot` 是面向 Hyperliquid 永续合约的本地历史回测引擎。它用高精度行情重放执行确定性回测，支持多核共享内存参数寻优，并在独立 V8 实例里运行 TypeScript 策略测试。示例使用仓库附带的历史行情，无需交易账户。

## 从源码运行

安装 Rustup、系统链接器和 C/C++ 构建工具。工具链版本由 [rust-toolchain.toml](rust-toolchain.toml) 指定。首次构建需要获取锁定的依赖和对应平台的 V8 预编译归档。离线构建前先准备 Cargo 缓存，并用 `RUSTY_V8_ARCHIVE` 指向本地归档。

在仓库根目录用 Bash 执行下列命令。Windows 可用 Git Bash。

```bash
cargo build --locked --release -p velot
engine=./target/release/velot
"$engine" --build-info

strategy=examples/strategies/observe-btc
book=crates/velo-backtest/tests/fixtures/opt_l2.parquet
replay=(--strategy "$strategy" --parquet "$book"
        --funding-catalog crates/velo-backtest/tests/fixtures/short-funding
        --from 1704083260000 --to 1704083278000 --json)
"$engine" run "${replay[@]}"
"$engine" opt "${replay[@]}" --param log_every=1,2,5 --jobs 2

cargo run --locked --release -q -p velot --example observe_test | "$engine" test
```

[observe-btc](examples/strategies/observe-btc) 只观察行情，不下单。示例使用附带的合成资金费目录，时间范围以 Unix 毫秒表示。`run` 输出回放摘要，`opt` 比较三种报价日志采样间隔，默认每条报价都记录。这个示例演示参数扫描，收益相同是预期结果。

`test` 从标准输入读取带摘要的 JSON 测试包。[打包示例](apps/velot/examples/observe_test.rs) 编译该策略的测试文件，管道右侧返回各用例结果。批量运行可使用 `test --jsonl`，每行一个请求。用 `cargo test --locked -p velo-backtest --test golden_parity` 验证 G1–G5 黄金快照。

单独验证引擎时可运行以下测试。完整工作区还包含面向另行分发的 `velo` 客户端的进程间集成测试，如 `headless_backtest` 和 `schedule_faults` 中的 CLI 用例。运行这些用例前，将配套客户端与调试版 `velot` 放在 `target/debug` 下。

```bash
cargo test --locked -p velo-command -p velo-strategy-bundler -p velo-strategy-step
cargo test --locked -p velo-backtest --no-default-features
cargo test --locked -p velot --test commands
```

## 模块与许可

| 目录 | 用途 | SPDX |
| --- | --- | --- |
| [velot](apps/velot) | 命令行、批处理与本机服务 | LGPL-3.0-or-later |
| [velo-backtest](crates/velo-backtest) | 行情重放、撮合与寻优 | LGPL-3.0-or-later |
| [velo-engine-core](crates/velo-engine-core) | 订单规划与预交易风控 | LGPL-3.0-or-later |
| [velo-strategy-step](crates/velo-strategy-step) | 策略逐帧执行与决策 | LGPL-3.0-or-later |
| [velo-ts-runtime](crates/velo-ts-runtime) | V8 隔离执行与指标 | LGPL-3.0-or-later |
| [velo-venues-core](crates/velo-venues-core) | 合约规格与资金费 | LGPL-3.0-or-later |
| [velo-command](crates/velo-command) | 命令协议和策略工程 | MIT OR Apache-2.0 |
| [velo-strategy-bundler](crates/velo-strategy-bundler) | TypeScript 编译和静态检查 | MIT OR Apache-2.0 |
| [@velo/strategy-sdk](packages/strategy-sdk) | 策略接口与测试工具 | MIT OR Apache-2.0 |
| [策略示例](examples/strategies) 与 [量化工作流](skills/velo-quant/SKILL.md) | 示例工程和操作参考 | MIT OR Apache-2.0 |

自编策略的版权归作者。参阅 [LGPL 与 GPL 正文](LICENSE-LGPL-3.0)、[MIT](LICENSE-MIT)、[Apache 2.0](LICENSE-APACHE)、[分发说明](NOTICE) 和 [第三方清单](THIRD_PARTY_LICENSES.md)。

## 替换本地引擎

使用另行分发的 `velo` 客户端时，可将自己编译的 `velot`（Windows 为 `velot.exe`）放到客户端同级目录，或设置 `VELO_VELOT_BIN` 指向它的绝对路径。先结束自己的本地回测服务，再启动新任务。替换版本需保持进程种类、IPC 协议、引擎一致性版本和 SDK 版本及摘要兼容。
