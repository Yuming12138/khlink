# iPhone 网页版（Windows 试验版）

在 Windows 上装包含新版桌面控制台和连接器的 khLink 安装包。打开 khLink，在「手机连接」点 **iPhone 网页版**。用 iPhone 系统的「相机」扫电脑显示的二维码，点出现的 HTTPS 链接；Safari 打开页面后会自动配对。手机不用装 khLink、不用输入服务器地址，也不需要 khLink 账号。

网页版显示这台电脑最近的 Codex 会话，允许在原会话发送文本，并回答连接器转发的选择题或批准／拒绝请求。仅在连接器能够安全定位原问题时支持一部分由 Codex 桌面端接收的选择题；没有操作按钮的桌面端待处理事项仍须在电脑上完成。试验版不做其他智能体、附件、锁屏推送或离线局域网配对。

## 连接与重连

- 电脑要保持开机联网。网页随连接器一起安装，经现有 Cloudflare 临时通道提供，不需要租服务器，也不走作者的官方中转。此版没有接入 [自建中转](self-hosting.md) 或官方账号中转。
- iPhone 二维码与 Android 二维码分开。一次配对码有效期 5 分钟；成功后原二维码不能重复使用。一个电脑同时只保留一路活动直连。如果另一手机仍在用，先在 Windows 上点「断开直连」再生成新码。
- Safari 在当前标签页刷新后可以尝试恢复配对。iOS 退到后台、手机网络切换或通道断开时，回到页面可重连；电脑重新启动、临时网址变化时需要重新扫码。点「退出此设备」会清除该页保存的配对信息；若仍在线也会通知电脑撤销该浏览器配对。重新扫码并配对会使先前的浏览器配对失效。
- 二维码包含一次性配对密钥，请勿转发。密钥放在 URL 的 `#` 后，不随 HTTP 请求发送，网页读取后会从地址栏移除；WebSocket 消息复用 XChaCha20-Poly1305 加密。网页登录加载同一临时地址提供的脚本，所以 Safari 路线仍信任该 HTTPS 通道完整地传递应用页面，不是手机原生安装包。

## 构建与验证

桌面端与后台连接器都变更了，旧 EXE 关掉重开不会加载这些源码。先从本分支执行 `npm pack --workspace fengzhu-connect`，再按[一体化安装包文档](combined-installer.md#构建)使用 `ops/build-combined-installer.ps1 -ConnectorTgz <新生成的连接器包>`。安装新版后重启 khLink 即可，不需要重启 Windows。

- `node --test fengzhu-connect/test/iphone-web.test.js kh-link-desktop/test/flows.test.cjs`：验证邀请、请求路径、加密分片、重连、撤销和 Windows 入口。
- `node ops/test/manual/iphone-safari-smoke.js <Playwright 模块目录> [截图输出目录]`：使用 Playwright 的 WebKit iPhone 模拟设备，验证扫码链接、会话读取、批准、回答、发送、刷新重连和退出。测试只用本机模拟数据，不连接真实账号或开启公网通道。
