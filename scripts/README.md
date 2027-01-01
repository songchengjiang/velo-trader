# 导出与本地打包

在本仓根目录使用 Git、Bash、Python 3.11 或更新版本和指定的 Rust 工具链。先准备锁定的 Cargo 依赖缓存与宿主平台的 `RUSTY_V8_ARCHIVE`。导出、检查和打包均在本机完成。

```bash
bash scripts/export-velot-oss.sh ../velot-export
bash scripts/verify-velot-oss-export.sh --self-test
bash scripts/verify-velot-oss-export.sh --run-tests
bash scripts/package-local-release.sh --out-dir ../velo-dist
```

导出使用白名单目录内已加入 Git 索引的文件，读取当前工作区内容。新增源码请先暂存。目的目录须在工作树外，`--force` 会替换已有内容。独立引擎的构建与运行示例见[导出仓说明](../README.oss.md)。

Windows 也可使用 `./scripts/package-local-release.ps1 -OutDir ../velo-dist`。默认构建 release 版的 `velo` 和 `velot`。复用本地构建时传入 `--bin-dir target/debug` 或 `-BinDir target/debug`。用输出目录中的 `SHA256SUMS` 核对归档后解包，在解包目录运行 `bash install.sh --no-modify-path` 或 `.\install.ps1 -NoModifyPath`。默认安装到用户主目录下的 `.velo`，可用 `VELO_INSTALL_DIR` 指定前缀。安装本身无需 Python。
