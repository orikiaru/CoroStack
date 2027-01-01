#pragma once

#include "oi_bytes.h"
#include <array>
#include <cstdint>
#include <cstring>

namespace OI::Net
{
class UDP_Channel;
// 配对服务为每一代连接生成两份票据，经可信信令分别发给两端。不得复用或记录密钥。
// Issue a fresh pair per connection over trusted signaling. Never reuse or log the keys.
struct KcpTicket
{
	uint32_t iConversation = 0;
	std::array<uint8_t, 32> vSendKey{};
	std::array<uint8_t, 32> vReceiveKey{};
};

// 每个可靠会话独占的 KCP 状态。业务仍使用管理器分配的 sid。
// Per-session KCP state. Applications use the manager's session ID.
class KCPSession
{
	friend class SessionManager;
	friend class UDP_Channel;
	class Peer;
	// 仅在启用过 KCP 的 UDP 绑定上保留。长度字最高位为 1，不可能是合法的 RPC 帧。
	// Reserved only on UDP bindings opted into KCP. The high length bit excludes valid RPC frames.
	static constexpr std::array<uint8_t, 8> m_vPrefix{'O', 'I', 'K', 'C', 'P', 1, 0, 0xff};
	static bool IsPacket(const ::OI::Base::Bytes& stPacket)
	{
		return stPacket.Size() >= m_vPrefix.size() && std::memcmp(stPacket.Data(), m_vPrefix.data(), m_vPrefix.size()) == 0;
	}

	// Submit 持会话锁，Matches 持管理器锁，收发驱动只在 poll 上运行。
	// Submit holds the session lock, Matches holds the manager lock, and poll drives the transport.
	virtual int32_t Submit(::OI::Base::Bytes& stMessage) = 0;
	virtual void Input(const ::OI::Base::Bytes& stPacket) = 0;
	virtual void Update(uint64_t iNowMilliseconds) = 0;
	virtual void SendClose() = 0;
	virtual bool Matches(const KcpTicket& stTicket) const = 0;
	virtual bool Ready() const = 0;

  public:
	virtual ~KCPSession() = default;
	// 一次提交一条非空消息。数据报连同认证信息不超过 1200 字节。
	// One non-empty message per send. Authenticated datagrams never exceed 1200 bytes.
	static constexpr size_t iMaxMessageBytes = 128 * 1024;
	static constexpr size_t iMaxPacketBytes = 1200;
	static int32_t CreatePair(KcpTicket& stFirst, KcpTicket& stSecond);
};
}
