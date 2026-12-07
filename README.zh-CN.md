# T3 Code Notifier

[English](README.md)

[图文使用指南](https://sumuyunxi.github.io/t3-code-notifier/)

T3 Code 主会话完成、失败或需要你处理时，手机会收到通知。完成通知会等子代理和后台任务都处理完毕再发送。审批、提问、填写密钥和关联环境的请求也会触发提醒。

通知只包含状态、会话标题和本地时间。工具以只读方式访问 T3 Code 数据库，会话消息和请求详情留在 Mac 上。你选用的推送服务会收到通知，建议使用可以对外分享的会话标题。

整个工具只有一个 Python 文件，无需安装第三方依赖。

## 一分钟上手

1. 在 iPhone 上安装并打开 Bark，允许发送通知，复制示例推送链接或设备密钥。[Bark 项目及 App Store 链接](https://github.com/Finb/Bark)
2. 在 Mac 上打开「终端」，运行安装命令。

   ```sh
   curl -fsSL 'https://raw.githubusercontent.com/sumuyunxi/t3-code-notifier/main/install.sh' | bash
   ```

   也可以克隆仓库后安装。

   ```sh
   git clone 'https://github.com/sumuyunxi/t3-code-notifier.git'
   cd t3-code-notifier
   bash install.sh
   ```

   如果已经克隆了仓库，直接在仓库内运行 `bash install.sh` 即可。

3. 选择 `bark`，按提示粘贴推送链接或设备密钥。输入内容不会回显。安装程序会发送测试通知，在测试通过后把凭证保存到权限为 `0600` 的本地 `config.json`，启动 LaunchAgent 并显示状态。然后在手机上确认收到测试通知。

## 支持的推送渠道

| 渠道 | 安装时选择 | 所需凭证 |
| --- | --- | --- |
| Bark | `bark` | 设备密钥或完整推送链接，支持自建服务。[Bark](https://github.com/Finb/Bark) |
| PushPlus 推送加 | `pushplus` | 账号中的推送 token。[PushPlus](https://www.pushplus.plus/) |
| Server酱 Turbo / SC3 | `serverchan` | 对应版本的 SendKey。[获取 SendKey](https://sct.ftqq.com/docs/getting-started/sendkey/) |

## 日常管理

```sh
notifier="$HOME/Library/Application Support/T3 Notifier/notifier.py"
python3 "$notifier" --status     # 查看通知开关和 LaunchAgent 状态
python3 "$notifier" --disable    # 暂停通知（也可用 --off）
python3 "$notifier" --enable     # 恢复通知（也可用 --on）
python3 "$notifier" --toggle     # 切换通知开关
python3 "$notifier" --test       # 发送测试通知
python3 "$notifier" --setup      # 更换推送渠道或凭证并测试
python3 "$notifier" --install    # 使用已保存的配置安装并启动 LaunchAgent
python3 "$notifier" --uninstall  # 停止并移除 LaunchAgent
```

通知默认开启，切换开关无需重启 LaunchAgent。暂停会丢弃待发送的通知，并跳过暂停期间的活动。恢复后只提醒新活动。运行 `--test` 前请先开启通知。

LaunchAgent 在你的 macOS 用户登录会话中运行。卸载时会保留本地配置和通知记录。首次运行会记录已有的历史消息，之后只提醒新活动。

## 常见问题

- **Clash Verge 的 TUN 模式下，Bark 连接出现 TLS 超时。** 在当前配置中加入 `DOMAIN,api.day.app,DIRECT`，放在匹配范围更广的规则前。使用自建 Bark 服务时，将域名替换为自己的服务域名。[Clash Verge 规则文档](https://www.clashverge.dev/guide/rules.html)
- **PushPlus 返回 905。** 在 PushPlus 账号中完成实名认证。[PushPlus 实名认证说明](https://www.pushplus.plus/doc/function/verify.html)
- **LaunchAgent 未加载。** 登录 Mac 桌面后从「终端」运行安装程序，并查看 `--status` 和安装目录中的 `notifier.log`。
- **测试通知能收到，却没有 T3 Code 提醒。** 在同一台 Mac 上打开 T3 Code Beta，并用一个新会话测试。工具读取的是本机上的 T3 Code 数据库。

解决推送问题后，运行 `--test` 可以检验已保存的凭证。需要输入新凭证时，重新运行 `--setup`。

## 系统要求与许可

- macOS，需登录桌面
- 在同一台 Mac 上安装并运行过 T3 Code Beta
- Python 3.9 或以上，且 SQLite 支持 JSON 函数。支持 Apple 提供的 Python 3.9 和 Homebrew 的 Python 3.12。

[MIT 许可证](LICENSE)
