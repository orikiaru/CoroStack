#include "oi_udp_channel.h"
#include "oi_errno.h"
#include "oi_log.h"
#include "oi_net_os.h"
#include "oi_poll.h"
#include "oi_session.h"
#include "oi_session_manager.h"
#include "oi_duration.h"
#include <algorithm>
#include <uv.h>
namespace OI
{
namespace Net
{

UDP_Channel::UDP_Channel(NetSocket stSocketLocal, SessionManager* pMgr, uint16_t iLocalPort, Session* pPeer)
    : Channel(stSocketLocal, pPeer), m_pSessionManager(pMgr), m_iLocalPort(iLocalPort)
{
}

int32_t UDP_Channel::StartBind(SessionManager* pMgr)
{
	const int32_t iThreadStatus = Poll::GetInstance().CheckThreadAccess("UDP_Channel::StartBind");
	if (iThreadStatus != OI_OK)
	{
		return iThreadStatus;
	}
	if (!pMgr)
	{
		return OI_ERR_INVALID_ARGUMENT;
	}

	if (!Poll::GetInstance().InLoopThread())
	{
		return Poll::GetInstance().StartListener([](void* pArgument)
		{
			return StartBind(static_cast<SessionManager*>(pArgument));
		}, pMgr);
	}
	if (pMgr->pUdpChannel)
	{
		LOG_ERROR("UDP_Channel::StartBind already bound id=%s", pMgr->GetIDString().c_str());
		return OI_ERR_EXIST;
	}
	NetAddr stAddr;
	if (!stAddr.Init(pMgr))
	{
		return OI_ERR_INVALID_ARGUMENT;
	}
	net_socket_t iDescriptor = stAddr.CreateUdp(true);
	if (iDescriptor == INVALID_SOCKET_ID)
	{
		LOG_ERROR("UDP_Channel::StartBind id=%s, err=%s", pMgr->GetIDString().c_str(), NetOs_StrError(errno));
		return OI_ERR_SOCKET;
	}
	if (NetOs_BindDatagram(iDescriptor, stAddr.NetAttrPtr(), stAddr.NetAttrLen()) != 0)
	{
		LOG_ERROR("UDP_Channel::StartBind bind id=%s, err=%s", pMgr->GetIDString().c_str(), NetOs_StrError(errno));
		NetOs_Close(iDescriptor);
		return OI_ERR_BIND;
	}
	sockaddr_storage stLocal;
	memset(&stLocal, 0, sizeof(stLocal));
	socklen_t iLength = sizeof(stLocal);
	NetAddr stBound;
	if (NetOs_GetSockName(iDescriptor, (sockaddr*)&stLocal, &iLength) != 0 || !stBound.Init((const sockaddr*)&stLocal, iLength))
	{
		LOG_ERROR("UDP_Channel::StartBind getsockname id=%s, err=%s", pMgr->GetIDString().c_str(), NetOs_StrError(errno));
		NetOs_Close(iDescriptor);
		return OI_ERR_BIND;
	}
	NetSocket stSocketLocal;
	stSocketLocal.Init(iDescriptor, pMgr);
	std::unique_ptr<UDP_Channel> pChannelLocal(new UDP_Channel(stSocketLocal, pMgr, stBound.Port(), nullptr));
	auto& stPoll = Poll::GetInstance();
	const int32_t iRegisterStatus = stPoll.IOEventRegister(pChannelLocal.get(), true, false);
	if (iRegisterStatus != OI_OK)
	{
		return iRegisterStatus;
	}
	const uint64_t iIdle = pMgr->IdleTimeoutMilliseconds();
	auto pTimer = std::make_unique<uv_timer_t>();
	int iStatus = uv_timer_init(stPoll.Loop(), pTimer.get());
	if (iStatus == 0)
	{
		uv_timer_t* pIdle = pTimer.release();
		stPoll.AdoptWatchTimer(pChannelLocal.get(), pIdle);
		pChannelLocal->m_pTimer = pIdle;
		pIdle->data = pChannelLocal.get();
		uint64_t iRepeat = 1000;
		if (iIdle < 4000)
		{
			iRepeat = iIdle / 4;
			if (iRepeat == 0)
			{
				iRepeat = 1;
			}
		}
		pChannelLocal->m_iIdlePeriodMilliseconds = iRepeat;
		pChannelLocal->m_iNextIdleMilliseconds = ::OI::Timer::SteadyMilliseconds() + iRepeat;
		iStatus = uv_timer_start(pIdle, [](uv_timer_t* pHandle)
		{
			static_cast<UDP_Channel*>(pHandle->data)->OnTimer();
		}, iRepeat, iRepeat);
	}
	if (iStatus != 0)
	{
		LOG_ERROR("UDP_Channel::StartBind idle timer id=%s err=%s (%d)", pMgr->GetIDString().c_str(), uv_strerror(iStatus), iStatus);
		return OI_ERR_FAIL;
	}
	pMgr->pUdpChannel = pChannelLocal.release();
	return OI_OK;
}

void UDP_Channel::StartKcpUpdates()
{
	// 只投递进程常驻的绑定通道。工人不持对端锁等 poll，升级后立即关闭也安全。
	Poll::GetInstance().PostOnLoop([](void* pArgument)
	{
		auto* pBinding = static_cast<UDP_Channel*>(pArgument);
		{
			::OI::Thread::MutexGuard stGuard(pBinding->m_pSessionManager->m_stUdpPeerLock);
			if (pBinding->m_bStopping || !pBinding->m_bKcpTicking)
			{
				return;
			}
		}
		uv_timer_set_repeat(pBinding->m_pTimer, std::min<uint64_t>(10, pBinding->m_iIdlePeriodMilliseconds));
		const int iStatus = uv_timer_again(pBinding->m_pTimer);
		if (iStatus != 0)
		{
			LOG_ERROR("KCP udp timer id=%s error=%s (%d)", pBinding->m_pSessionManager->GetIDString().c_str(), uv_strerror(iStatus), iStatus);
			pBinding->ClosePeersOnStop();
		}
	}, this);
}

void UDP_Channel::OnTimer()
{
	const uint64_t iNow = ::OI::Timer::SteadyMilliseconds();
	if (uv_timer_get_repeat(m_pTimer) == m_iIdlePeriodMilliseconds || iNow >= m_iNextIdleMilliseconds)
	{
		m_iNextIdleMilliseconds = iNow + m_iIdlePeriodMilliseconds;
		m_pSessionManager->CloseIdleUdpPeers();
	}
	// 只有一张地址表。工人能新增或升级会话，只有 poll 能销毁通道。
	std::vector<UDP_Channel*> vPeers;
	{
		::OI::Thread::MutexGuard stLock(m_pSessionManager->m_stUdpPeerLock);
		if (!m_bKcpTicking || m_bStopping)
		{
			return;
		}
		for (const auto& [sEndpoint, pPeer] : m_pSessionManager->m_mUdpPeers)
		{
			if (pPeer->m_pKcp)
			{
				vPeers.push_back(pPeer);
			}
		}
		if (vPeers.empty())
		{
			m_bKcpTicking = false;
			uv_timer_set_repeat(m_pTimer, m_iIdlePeriodMilliseconds);
			return;
		}
	}
	for (auto* pPeer : vPeers)
	{
		if (!pPeer->pSession->IsClosed())
		{
			pPeer->m_pKcp->Update(iNow);
		}
	}
}

void UDP_Channel::ClosePeersOnStop()
{
	{
		::OI::Thread::MutexGuard stLock(m_pSessionManager->m_stUdpPeerLock);
		m_bStopping = true;
	}
	// 锁内已禁止工人重开，删除只在下批 poll 执行。出锁再唤醒等待者。
	for (const auto& [sEndpoint, pPeer] : m_pSessionManager->m_mUdpPeers)
	{
		m_pSessionManager->CloseSession(pPeer->pSession->GetSessionID());
	}
}

int32_t UDP_Channel::AllowSend()
{
	if (!pSession)
	{
		return OI_ERR_INVALID_ARGUMENT;
	}
	if (pSession->IsClosed())
	{
		if (!pSession->bPeerClosing)
		{
			pSession->bPeerClosing = true;
			// 可靠会话按未确认的明文字节计数，不能扣带协议头的线包长度。
			pSession->iQueuedBytes = 0;
			m_vPackets.clear();
			m_stRecycle.pArgument = this;
			m_stRecycle.fnCall = [](void* pArgument)
			{
				auto* pChannel = static_cast<UDP_Channel*>(pArgument);
				if (pChannel->m_pKcp && pChannel->pSession->GetError() == SESSION_MANAGER_NORMAL_CLOSE)
				{
					pChannel->m_pKcp->SendClose();
				}
				pChannel->m_pSessionManager->RecycleUdpPeer(pChannel->pSession);
				delete pChannel;
			};
			Poll::GetInstance().PostOnLoop(m_stRecycle);
		}
		return OI_ERR_CONNECT;
	}
	return QueuePacket(false);
}

int32_t UDP_Channel::QueuePacket(bool bFramed, bool bPlainUdp)
{
	::OI::Base::Bytes stOutput;
	pSession->SwapOutBuff(stOutput);
	if (stOutput.Size() == 0)
	{
		return OI_OK;
	}
	if (pSession->bPeerIdleExpired)
	{
		return OI_ERR_CONNECT;
	}
	if (m_pKcp && !bPlainUdp)
	{
		return m_pKcp->Submit(stOutput);
	}
	if (m_pKcp && KCPSession::IsPacket(stOutput))
	{
		return OI_ERR_INVALID_ARGUMENT;
	}
	// 入队前拒绝的整包由 SendResult 退还额度。
	const size_t iMaxDatagramBytes = pSession->stPeerAddr.Family() == AF_INET ? 65507 : 65527;
	if (stOutput.Size() > iMaxDatagramBytes)
	{
		return OI_ERR_INVALID_ARGUMENT;
	}
	QueueDatagram(stOutput, bFramed, false);
	return OI_OK;
}

void UDP_Channel::QueueDatagram(::OI::Base::Bytes& stOutput, bool bFramed, bool bKcp)
{
	// 1200 字节仅限制合包。单条大帧仍可按数据报上限原样发送。
	constexpr size_t iBatchBytes = 1200;
	if (bFramed && !m_vPackets.empty() && m_vPackets.back().bFramed && m_vPackets.back().stData.Size() + stOutput.Size() <= iBatchBytes)
	{
		m_vPackets.back().stData.Append(stOutput);
		return;
	}
	m_vPackets.push_back({std::move(stOutput), bFramed, bKcp});
	if (m_vPackets.size() == 1)
	{
		Poll::GetInstance().ChangeEvents(m_pSessionManager->pUdpChannel, IO_EV_WRITE, 0);
	}
}

void UDP_Channel::SendCloseDatagram(const ::OI::Base::Bytes& stPacket)
{
	// 关闭通知只尝试一次，收不到时对方仍会按接收超时回收。
	int iSent;
	do
	{
		iSent = NetOs_SendTo(stSocket.GetSocket(), stPacket.Data(), stPacket.Size(), pSession->stPeerAddr.NetAttrPtr(), pSession->stPeerAddr.NetAttrLen());
	} while (iSent < 0 && errno == EINTR);
	if (iSent < 0 || static_cast<size_t>(iSent) != stPacket.Size())
	{
		LOG_TRACE("KCP close sid=%d sent=%d errno=%d", pSession->GetSessionID(), iSent, iSent < 0 ? errno : 0);
	}
}

// 每轮只取本对端的一包。会话锁保护出队，发送通知在锁外执行，允许回调重入管理器。
bool UDP_Channel::Flush()
{
	for (int iRound = 0; iRound < 8; ++iRound)
	{
		size_t iSize = 0;
		{
			::OI::Thread::MutexGuard stLock(pSession->stLocker);
			if (pSession->IsClosed() || pSession->bPeerIdleExpired || m_vPackets.empty())
			{
				return false;
			}
			auto& stDatagram = m_vPackets.front();
			auto& stPacket = stDatagram.stData;
			int iSent;
			do
			{
				iSent = NetOs_SendTo(stSocket.GetSocket(), stPacket.Begin(), stPacket.Size(), pSession->stPeerAddr.NetAttrPtr(), pSession->stPeerAddr.NetAttrLen());
			} while (iSent < 0 && errno == EINTR);
			if (iSent < 0 && errno == EAGAIN)
			{
				return true;
			}
			const int iError = iSent < 0 ? errno : 0;
			iSize = stPacket.Size();
			const bool bKcp = stDatagram.bKcp;
			// OnBytesSend 可以关闭会话、清空队列或再发送。先完成本包出队，回调后不再访问队首。
			m_vPackets.pop_front();
			if (iSent < 0 || static_cast<size_t>(iSent) != iSize)
			{
				LOG_ERROR("UDP sendto sid=%d bytes=%zu sent=%d errno=%d", pSession->GetSessionID(), iSize, iSent, iError);
				if (!bKcp)
				{
					pSession->iQueuedBytes -= iSize;
				}
				continue;
			}
			if (bKcp)
			{
				continue;
			}
			if (!m_pKcp)
			{
				pSession->iPeerActive.store(::OI::Timer::SteadyMilliseconds(), std::memory_order_relaxed);
			}
		}
		pSession->OnBytesSend(iSize);
	}
	::OI::Thread::MutexGuard stLock(pSession->stLocker);
	return !m_vPackets.empty();
}

void UDP_Channel::DataOut()
{
	// 先撤本次写关注。扫描中有新包入空队时，发送方会重新开启，避免覆盖唤醒。
	Poll::GetInstance().ChangeEvents(this, 0, IO_EV_WRITE);
	std::vector<UDP_Channel*> vPeers;
	{
		::OI::Thread::MutexGuard stLock(m_pSessionManager->m_stUdpPeerLock);
		vPeers.reserve(m_pSessionManager->m_mUdpPeers.size());
		for (const auto& [sEndpoint, pChannel] : m_pSessionManager->m_mUdpPeers)
		{
			vPeers.push_back(pChannel);
		}
	}
	// 只有 poll 回收通道，本轮内指针有效；发送时不持 peer 表锁。
	bool bPending = false;
	for (auto* pChannel : vPeers)
	{
		if (pChannel->Flush())
		{
			bPending = true;
		}
	}
	if (bPending)
	{
		Poll::GetInstance().ChangeEvents(this, IO_EV_WRITE, 0);
	}
}

void UDP_Channel::DataIn()
{
	m_stInput.Reserve(64 * 1024);
	// 水平触发。一轮收够包数就先让出，剩下的下一轮再来。
	for (int iRound = 0; iRound < 64; ++iRound)
	{
		sockaddr_storage stFrom;
		memset(&stFrom, 0, sizeof(stFrom));
		socklen_t iLength = sizeof(stFrom);
		int iCount = NetOs_RecvFrom(stSocket.GetSocket(), m_stInput.Begin(), m_stInput.Capacity(), (sockaddr*)&stFrom, &iLength);
		if (iCount < 0)
		{
			if (errno == EINTR)
			{
				continue;
			}
			if (errno != EAGAIN)
			{
				LOG_TRACE("UDP_Channel::DataIn id=%s, err=%s", m_pSessionManager->GetIDString().c_str(), NetOs_StrError(errno));
			}
			return;
		}
		NetAddr stAddr;
		if (iCount == 0 || !stAddr.Init((const sockaddr*)&stFrom, iLength))
		{
			continue;
		}
		// 按包长拷一份交出去。收包缓冲留着下次用，不让每条会话各占一块 64K。
		::OI::Base::Bytes stPacket;
		stPacket.Append(m_stInput.Begin(), (size_t)iCount);
		Session* pPeer = nullptr;
		KCPSession* pReliable = nullptr;
		bool bKcpPacket = false;
		{
			::OI::Thread::MutexGuard stLock(m_pSessionManager->m_stUdpPeerLock);
			bKcpPacket = m_bKcpEnabled && KCPSession::IsPacket(stPacket);
			if (bKcpPacket)
			{
				// 旧包和未配对的探测不能隐式建连，也不能落到普通 UDP 回调。
				auto it = m_pSessionManager->m_mUdpPeers.find(stAddr.Endpoint());
				if (it == m_pSessionManager->m_mUdpPeers.end() || !it->second->m_pKcp)
				{
					continue;
				}
				pPeer = it->second->pSession;
			}
			else
			{
				pPeer = m_pSessionManager->OpenUdpPeerLocked(stAddr);
			}
			if (!pPeer || pPeer->IsClosed())
			{
				continue;
			}
			pReliable = static_cast<UDP_Channel*>(pPeer->pChannel)->m_pKcp.get();
			if (!pReliable)
			{
				pPeer->iPeerActive.store(::OI::Timer::SteadyMilliseconds(), std::memory_order_relaxed);
			}
		}
		// 本轮结束前通道仍在。升级后的普通探测既不续期，也不直接投给业务协议。
		if (bKcpPacket)
		{
			pReliable->Input(stPacket);
		}
		else if (pReliable)
		{
			try
			{
				m_pSessionManager->OnUdpDatagram(pPeer->GetSessionID(), stPacket);
			}
			catch (...)
			{
				LOG_ERROR("UDP datagram handler sid=%d", pPeer->GetSessionID());
			}
		}
		else
		{
			pPeer->SwapInBuff(stPacket);
		}
	}
}
}
}
