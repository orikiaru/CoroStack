# 版本与兼容性

简体中文 | [English](compatibility.en.md)

首个验证过的组合是 [Starter c779376](https://github.com/orikiaru/CoroStack-Starter/commit/c7793760103c7abcad44a7931fb90c20ce214b38) 和 [CoroStack e96d374](https://github.com/orikiaru/CoroStack/commit/e96d374b0b90ad598483ba38f2b9b1103ec90373)。Starter 提交中的子模块 gitlink 固定框架提交，是版本依据。该组合用于演示历史复现，新项目请使用 Starter 当前记录的框架提交，许可以所用版本为准。

## 查看和升级

在 Starter 仓库运行 `git ls-tree HEAD CoroStack` 查看记录的框架提交。升级时优先选择经过验证的 Starter 提交，执行 `git submodule update --init --recursive`，重新构建并运行 Starter 测试。自行升级框架时，在独立分支修改子模块指针，重新构建和测试，再记录验证结果。

## 在独立目录复现旧版

以下命令不改动已有工作目录。

```sh
git clone --no-checkout https://github.com/orikiaru/CoroStack-Starter.git CoroStack-Starter-old
cd CoroStack-Starter-old
git switch --detach c779376
git submodule update --init --recursive
```

按该版本的 README 从干净构建目录构建和测试。回退到其他版本时，将提交号替换为已验证的旧提交。

## 版本约定和兼容边界

预发布阶段拟采用 `v0.MINOR.PATCH`，例如 `v0.1.0`。新增能力或破坏性改动建议升 MINOR，向后兼容的修正建议升 PATCH。破坏性变更需要附迁移说明。框架发布前须核实验证情况并记录破坏性变更。

源码兼容需要根据变更和编译结果确认。不承诺二进制 ABI 兼容，应重新编译应用及依赖。跨版本 RPC 协议和数据库 schema 迁移须分别核对、测试并准备迁移或回退方案。

## 自动测试

- 框架的 [Starter 工作流](../.github/workflows/starter.yml) 使用固定的 Starter `c779376`，替换为当前待测的 CoroStack，在 Windows 和 Linux 的 `mt`、`st` 模式运行默认配置的端到端测试。
- [Starter](https://github.com/orikiaru/CoroStack-Starter) 测试自身固定的子模块版本，覆盖默认配置。
