# UDP

组件配置 `type = "udp"`。绑定通道是唯一调用 `recvfrom` 的通道，绑定后还没有会话。每个对端地址出现时才建一条会话及其发送通道；每条发送通道持有由绑定套接字复制的独立描述符，因此源端口一致。业务发送时通过会话号（sid）选择对端。业务仍走 `Session` 和 RPC，不自己 `recvfrom` / `sendto`。标准例子是 [`IpcUdp`](../../modules/ipcserver/inc/ipcudp.h#L11)。时序见 [单线程](../sequence-diagram/single-thread/udp.md) 和 [多线程](../sequence-diagram/multi-thread/udp.md)。

## 接口

| 用途 | 声明 |
| --- | --- |
| 绑定本端口并开始收 | [`StartServer` / `StartClient`](../../cbaselib/net/inc/oi_session_manager.h) |
| 按字面地址换成 sid | [`OpenPeer`](../../cbaselib/net/inc/oi_session_manager.h#L168) |
| 在已有会话上启用可靠收发 / 查询就绪 | [`EnableKcp` / `IsKcpReady`](../../cbaselib/net/inc/oi_session_manager.h#L171) |
| 发送普通 UDP 探测 | [`SendUdpDatagram`](../../cbaselib/net/inc/oi_session_manager.h#L177) |
| 这条会话的对端 | [`GetPeerAddr`](../../cbaselib/net/inc/oi_session_manager.h#L180) |
| 实际绑上的本端端口 | [`LocalPort`](../../cbaselib/net/inc/oi_session_manager.h#L165) |
| 发出一包 | [`SendBytes`](../../cbaselib/net/inc/oi_session_manager.h#L217) |

```toml
[IpcUdp]
ip = "127.0.0.1"
port = "0"
type = "udp"
```

```cpp
sid_t iSessionId = INVALID_SID;
const int32_t iCode = OpenPeer(sIp, sPort, iSessionId);
if (iCode != OI_OK)
{
	return iCode;
}
```

> **注意：** `StartServer` 和 `StartClient` 都只绑定配置的本端地址和端口，不指定远端；`co_await StartClient()` 可等待绑定结果。主动发送之前，先启动，再用 `OpenPeer` 显式指定对端并取得 sid。端口写 `"0"` 时用 [`LocalPort`](../../cbaselib/net/inc/oi_session_manager.h#L165) 取系统分配的端口。

> **注意：** `OpenPeer` 只认 IPv4/IPv6 字面地址，不解析域名。地址不对返回 `OI_ERR_INVALID_ARGUMENT`，还没启动返回 `OI_ERR_CONNECT`；失败时不修改输出会话号。

> **注意：** 以下为未升级的普通 UDP 行为：一个数据报必须装下完整帧。发送成功表示按 sid 入队；相邻 RPC/Notify 完整帧可自动合并，目标大小 1200 字节，超过目标的单帧仍单独发送。原始数据按次独立发送，即使外观像帧也不合并。端口以一个 peer 到通道的哈希表管理对端，遍历有包的通道，每个 peer 使用独立队列；成功不表示对端已收到。遇到 `EAGAIN` 保留队首，等可写后重试。超过 IPv4 的 65507 字节或 IPv6 的 65527 字节、队列繁忙或 sid 已失效时立即拒绝。入队后 `sendto` 发生硬错误或未接住整包时丢弃该包，不自动重发，也不调用 `OnBytesSend`。

> **注意：** 服务端收到请求时可使用请求上下文中的 sid 向该对端发起后续调用或通知；主动向尚未发包的对端发送时，须先用 `OpenPeer` 取得 sid。不要用绑定口代替对端会话号。

> **注意：** UDP 绑定不开 `SO_REUSEADDR`，两个进程抢不到同一个口。UDP 口不向 registry 登记。未升级的普通 UDP 会话按 `idle_timeout_ms` 检查活跃时间（默认 60000），这段时间没收没发就关闭会话。待发队列里还没发出去的包随会话丢掉，入队成功不保证送达。后续来包或 `OpenPeer` 会创建新会话。

## 同端口可靠 UDP

同一个 UDP 管理器可以为不同地址分别升级可靠收发；升级直接作用于已有 UDP 会话，保留原 sid、`CloneSession` 和 `SESSION_TYPE_UDP`。先各自绑定本地 UDP，配对方生成一对方向票据：

```cpp
OI::Net::KcpTicket stFirst;
OI::Net::KcpTicket stSecond;
int32_t iCode = OI::Net::KCPSession::CreatePair(stFirst, stSecond);
if (iCode != OI_OK)
{
    return iCode;
}
// 经独立可信且保密的信令分别向第一端发送 stFirst，第二端发送 stSecond。
```

两端收到各自票据及对端的字面 IP、端口后，在各自已绑定的管理器上执行以下代码。`stManager`、`sPeerIp`、`sPeerPort`、`stTicket` 和 `stMessage` 分别代表本端管理器、信令提供的对端地址、本端票据及应用准备好的非空消息：

```cpp
sid_t iSessionId = INVALID_SID;
int32_t iCode = stManager.OpenPeer(sPeerIp, sPeerPort, iSessionId);
if (iCode != OI_OK)
{
    return iCode;
}
iCode = stManager.EnableKcp(iSessionId, stTicket);
if (iCode != OI_OK)
{
    return iCode;
}
// 确认前发送会排队；确认完成后仍使用同一个 sid。
iCode = stManager.SendBytes(iSessionId, stMessage);
if (iCode != OI_OK)
{
    return iCode;
}
```

升级不会把已经发出的普通请求自动转成可靠请求，建议先等原请求完结。也可沿用管理器的 RPC / Notify 接口。`EnableKcp` 成功表示已启动升级，不代表对端已确认；框架在 UDP 上以认证的挑战和回显确认，确认前可靠消息排队等待。`IsKcpReady(sid)` 查询本端挑战是否已被对端确认。相同 sid 用相同票据重复启用返回成功，不同票据返回 `OI_ERR_EXIST`；多个不同地址使用各自的会话及票据。关闭不会降级回普通 UDP：彻底重开时双方需重新生成并交换一对票据，不复用、不记录密钥。

升级前普通 UDP 按原协议分发，本身不鉴权；业务须自行限制升级前可执行的操作。就绪状态不能证明此前收到的普通 UDP 消息可信。升级后该 sid 的普通数据报通过 `SendUdpDatagram` 发送，由管理器的 `OnUdpDatagram(sid, bytes)` 在 poll 线程接收，默认丢弃，不进入 RPC、不续期；回调中的数据只在回调期间有效，内容未认证。这个通道不重传，不能把来源地址当作认证。

KCP 上游没有内置握手；这里的认证挑战和外层封装是框架协议，不与裸 KCP 互通。认证和重放检查不加密内容，也不提供 NAT 穿透。绑定一旦启用过 KCP，就保留可靠包前缀；未配对或认证失败的可靠包被丢弃，不回落普通 UDP。

每次可靠发送是一条 1 字节到 128 KiB 的消息，包含协议帧头，零字节无效；可靠数据报连同认证信息最多 1200 字节。接收消息还受会话剩余接收额度限制，超出会关闭会话。成功表示已接纳，不表示对端已收到；队列满返回 `OI_ERR_BUSY`。KCP 负责分片和重传，超时或重传失败会关闭会话。升级后 `idle_timeout_ms` 从启用时开始计时，对端确认挑战或通过认证并成功输入 KCP 的活动会刷新计时；单靠本地发送、重传或普通 UDP 探测不续期。

使用可靠会话的程序按线程模式额外链接 `kcp_static`（单线程）或 `kcp_m_static`（多线程）；未开启 KCP 的普通 UDP 不需要链接它们。KCP 使用 OpenSSL Crypto；其构建目标带上相应依赖。
