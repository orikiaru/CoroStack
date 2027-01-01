#pragma once
#include "oi_bytes.h"
#include "oi_channel.h"
#include "oi_header.h"
#include "oi_kcp_session.h"
#include "oi_poll.h"
#include <deque>
#include <memory>
struct uv_timer_s;
namespace OI
{
namespace Net
{

class SessionManager;
// 绑定口负责读。每个 peer 通过 dup 取得自己的描述符和通道，在本会话的 fd 上发送整包。
// The bound socket reads. Each peer gets its own descriptor via dup and a channel, then sends whole datagrams on its session descriptor.
class UDP_Channel : public Channel
{
	friend class SessionManager;
	friend class Session;
	friend class KCPSession;
	friend class Poll;
	SessionManager* m_pSessionManager;
	uint16_t m_iLocalPort;
	::OI::Base::Bytes m_stInput;
	// 每项是一个发往本 peer 的完整数据报。相邻协议帧可合包；裸包独占一项。
	// Each entry is a complete datagram for this peer. Adjacent protocol frames can share one, but raw packets always have their own.
	struct Datagram
	{
		::OI::Base::Bytes stData;
		bool bFramed;
		bool bKcp;
	};
	std::deque<Datagram> m_vPackets;
	// 仅可靠发送通道持有。普通 UDP 不构造 KCP 或引入其库依赖。
	// Owned only by a reliable peer. Plain UDP has no KCP library dependency.
	std::unique_ptr<KCPSession> m_pKcp;
	// 由发送通道持有，关闭时只投递一次，回调内回收通道。
	// An embedded node posted once at close. Its callback reclaims the peer channel.
	Poll::QueuedCall m_stRecycle;
	// 以下计时状态由绑定通道持有，只有 poll 线程访问。
	// Timer state on the binding belongs to the poll thread.
	uv_timer_s* m_pTimer = nullptr;
	uint64_t m_iIdlePeriodMilliseconds = 0;
	uint64_t m_iNextIdleMilliseconds = 0;
	// 绑定通道分流与停止标记由管理器的 UDP 对端锁保护。
	// The manager's peer lock protects the binding's demultiplexing and shutdown flags.
	bool m_bKcpEnabled = false;
	bool m_bKcpTicking = false;
	bool m_bStopping = false;
	void StartKcpUpdates();
	void OnTimer();
	void ClosePeersOnStop();
	void SendCloseDatagram(const ::OI::Base::Bytes& stPacket);
	void QueueDatagram(::OI::Base::Bytes& stOutput, bool bFramed, bool bKcp);
	int32_t QueuePacket(bool bFramed, bool bPlainUdp = false);
	bool Flush();
	UDP_Channel(NetSocket stSocketLocal, SessionManager* pMgr, uint16_t iLocalPort, Session* pPeer);

  public:
	static int32_t StartBind(SessionManager* pMgr);
	uint16_t LocalPort() const
	{
		return m_iLocalPort;
	}
	int32_t AllowSend() override;
	void DataIn() override;
	void DataOut() override;
	bool TryClose() override
	{
		return false;
	}
};
}
}
