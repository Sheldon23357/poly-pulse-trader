# Open Source Checklist

发布到 GitHub 前建议逐项检查：

- [ ] 当前目录已经初始化为干净 Git 仓库，且没有提交过 `.env`、私钥、API secret、交易数据库或日志。
- [ ] `git status --ignored --short` 确认 `.env`、`.runtime/`、`reports/`、`dashboard/node_modules/`、`dashboard/dist/` 都被忽略。
- [ ] 运行一次敏感词扫描：

  ```bash
  rg --hidden -g '!.git/**' -g '!.venv/**' -g '!dashboard/node_modules/**' \
    -g '!.runtime/**' -g '!reports/**' \
    -i '(private[_-]?key|api[_-]?key|secret|password|mnemonic|seed|0x[a-f0-9]{64})'
  ```

- [ ] 检查 README、docs、示例配置里没有个人地址、订单 ID、交易哈希、绝对本机路径或未公开策略日志。
- [ ] 确认 `config/*.plist` 没有进入提交，它们包含本机绝对路径。
- [ ] 确认 `.env.example` 只包含空值或安全默认值。
- [ ] 确认许可证文件中的版权名、年份和许可证类型。
- [ ] 如果曾经把真实私钥贴进聊天、日志、Issue、commit 或截图，发布前更换私钥并迁移资金。

推荐的首次提交流程：

```bash
git init
git add .
git status --short
git status --ignored --short
git commit -m "Initial open-source release"
```
