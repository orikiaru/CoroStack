#include "oi_kcp_session.h"
#include "oi_bytes_stream.h"
#include "oi_duration.h"
#include "oi_errno.h"
#include "oi_log.h"
#include "oi_poll.h"
#include "oi_session_manager.h"
#include "oi_udp_channel.h"
#include <ikcp.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <atomic>
#include <cerrno>
#include <deque>
#include <memory>

namespace OI::Net
{
namespace
{
bool ValidTicket(const KcpTicket& stTicket)
{
	constexpr std::array<uint8_t, 32> vEmpty{};
	return stTicket.iConversation != 0 && stTicket.vSendKey != vEmpty && stTicket.vReceiveKey != vEmpty && stTicket.vSendKey != stTicket.vReceiveKey;
}
}

int32_t KCPSession::CreatePair(KcpTicket& stFirst, KcpTicket& stSecond)
{
	if (&stFirst == &stSecond)
	{
		return OI_ERR_INVALID_ARGUMENT;
	}
	KcpTicket stNew;
	if (RAND_bytes(reinterpret_cast<unsigned char*>(&stNew.iConversation), sizeof(stNew.iConversation)) != 1 ||
	    RAND_priv_bytes(stNew.vSendKey.data(), static_cast<int>(stNew.vSendKey.size())) != 1 ||
	    RAND_priv_bytes(stNew.vReceiveKey.data(), static_cast<int>(stNew.vReceiveKey.size())) != 1 || !ValidTicket(stNew))
	{
		OPENSSL_cleanse(&stNew, sizeof(stNew));
		return OI_ERR_FAIL;
	}
	stFirst = stNew;
	stSecond = {stNew.iConversation, stNew.vReceiveKey, stNew.vSendKey};
	OPENSSL_cleanse(&stNew, sizeof(stNew));
	return OI_OK;
}

// 在原 UDP 对端上增加可靠消息能力，保留协议会话、sid 和本地端口。
class KCPSession::Peer final : public KCPSession
{
	static constexpr size_t m_iHeaderBytes = m_vPrefix.size() + sizeof(uint64_t);
	static constexpr size_t m_iTagBytes = 32;
	static constexpr size_t m_iMtu = iMaxPacketBytes - m_iHeaderBytes - m_iTagBytes;
	static constexpr size_t m_iSegmentBytes = m_iMtu - 24;
	static constexpr size_t m_iMaxSegments = 1024;
	static constexpr size_t m_iMaxDatagrams = 256;
	static constexpr size_t m_iProbeBytes = sizeof(uint32_t) + 1 + sizeof(uint64_t);
	static constexpr uint8_t m_iHello = 1;
	static constexpr uint8_t m_iConfirm = 2;
	static constexpr uint64_t m_iProbeIntervalMilliseconds = 150;
	static_assert(iMaxMessageBytes <= 127 * m_iSegmentBytes);

	// 通道持有本对象和协议会话的引用，物理释放只在 poll 上进行。
	UDP_Channel& m_stChannel;
	Session& m_stSession;
	KcpTicket m_stTicket;
	std::unique_ptr<ikcpcb, decltype(&ikcp_release)> m_pKcp;
	// 生产者与 poll 只共享这条队列和总额度，均在会话锁内访问。
	std::deque<::OI::Base::Bytes> m_vPending;
	size_t m_iSegments = 0;
	// 双方独立探测。只有对端认证并回显本端挑战后，才允许交付和发送可靠业务数据。
	uint64_t m_iChallenge = 0;
	uint64_t m_iNextProbeMilliseconds = 0;
	std::atomic<bool> m_bReady{false};
	// 外层序号按数据报递增。重传仍有新序号，允许一定范围的乱序，重复包不能续命。
	uint64_t m_iSent = 0;
	uint64_t m_iHighest = 0;
	uint64_t m_iReceived = 0;
	int32_t m_iOutputError = OI_OK;
	bool m_bOutputFull = false;

	static bool Sign(const std::array<uint8_t, 32>& vKey, const char* pData, size_t iSize, unsigned char* pTag)
	{
		size_t iLength = 0;
		auto* pResult = EVP_Q_mac(nullptr, "HMAC", nullptr, "SHA256", nullptr, vKey.data(), vKey.size(),
		    reinterpret_cast<const unsigned char*>(pData), iSize, pTag, m_iTagBytes, &iLength);
		return pResult != nullptr && iLength == m_iTagBytes;
	}

	bool Encode(const void* pData, size_t iSize, ::OI::Base::Bytes& stPacket)
	{
		if (iSize > m_iMtu || m_iSent == UINT64_MAX)
		{
			return false;
		}
		stPacket.Reserve(m_iHeaderBytes + iSize + m_iTagBytes);
		stPacket.Append(m_vPrefix.data(), m_vPrefix.size());
		::OI::Base::StoreLittleEndian(stPacket.End(), ++m_iSent);
		stPacket.Commit(sizeof(m_iSent));
		stPacket.Append(pData, iSize);
		if (!Sign(m_stTicket.vSendKey, stPacket.Data(), stPacket.Size(), reinterpret_cast<unsigned char*>(stPacket.End())))
		{
			return false;
		}
		stPacket.Commit(m_iTagBytes);
		return true;
	}

	bool AcceptPacket(const ::OI::Base::Bytes& stPacket)
	{
		const size_t iSize = stPacket.Size();
		if (iSize < m_iHeaderBytes + sizeof(uint32_t) + m_iTagBytes || iSize > iMaxPacketBytes ||
		    ::OI::Base::LoadLittleEndian<uint32_t>(stPacket.Data() + m_iHeaderBytes) != m_stTicket.iConversation)
		{
			return false;
		}
		std::array<uint8_t, m_iTagBytes> vTag;
		if (!Sign(m_stTicket.vReceiveKey, stPacket.Data(), iSize - m_iTagBytes, vTag.data()) ||
		    CRYPTO_memcmp(vTag.data(), stPacket.Data() + iSize - m_iTagBytes, m_iTagBytes) != 0)
		{
			return false;
		}
		const auto iSequence = ::OI::Base::LoadLittleEndian<uint64_t>(stPacket.Data() + m_vPrefix.size());
		if (iSequence > m_iHighest)
		{
			const uint64_t iShift = iSequence - m_iHighest;
			m_iReceived = iShift >= 64 ? 0 : m_iReceived << iShift;
			m_iHighest = iSequence;
		}
		const uint64_t iDistance = m_iHighest - iSequence;
		if (iSequence == 0 || iDistance >= 64 || (m_iReceived & (uint64_t{1} << iDistance)) != 0)
		{
			return false;
		}
		m_iReceived |= uint64_t{1} << iDistance;
		return true;
	}

	// 不能把异常抛过 C 回调。KCP 不处理 output 的错误，编码等不可恢复错误由 Update 收尾。
	static int Output(const char* pData, int iSize, ikcpcb*, void* pUser) noexcept
	{
		auto& stPeer = *static_cast<Peer*>(pUser);
		if (stPeer.m_iOutputError != OI_OK || stPeer.m_stSession.IsClosed())
		{
			return -1;
		}
		try
		{
			::OI::Base::Bytes stPacket;
			if (!stPeer.Encode(pData, static_cast<size_t>(iSize), stPacket))
			{
				stPeer.m_iOutputError = OI_ERR_ENCODE;
				return -1;
			}
			::OI::Thread::MutexGuard stLock(stPeer.m_stSession.stLocker);
			if (stPeer.m_stSession.IsClosed())
			{
				return -1;
			}
			if (stPeer.m_stChannel.m_vPackets.size() >= m_iMaxDatagrams)
			{
				// 同端口的普通探测也会占用线包队列。短时拥塞丢本次副本，原文仍在 KCP 中等待重传。
				if (!stPeer.m_bOutputFull)
				{
					LOG_TRACE("KCP datagram queue full sid=%d queued=%zu", stPeer.m_stSession.GetSessionID(), stPeer.m_stChannel.m_vPackets.size());
					stPeer.m_bOutputFull = true;
				}
				return -1;
			}
			stPeer.m_bOutputFull = false;
			stPeer.m_stChannel.QueueDatagram(stPacket, false, true);
			return 0;
		}
		catch (...)
		{
			stPeer.m_iOutputError = OI_ERR_FAIL;
			return -1;
		}
	}

	bool Matches(const KcpTicket& stTicket) const override
	{
		return stTicket.iConversation == m_stTicket.iConversation && stTicket.vSendKey == m_stTicket.vSendKey &&
		       stTicket.vReceiveKey == m_stTicket.vReceiveKey;
	}

	bool Ready() const override
	{
		return m_bReady.load(std::memory_order_acquire);
	}

	void SendProbe(uint8_t iCommand, uint64_t iChallenge)
	{
		std::array<char, m_iProbeBytes> vProbe;
		::OI::Base::StoreLittleEndian(vProbe.data(), m_stTicket.iConversation);
		vProbe[4] = static_cast<char>(iCommand);
		::OI::Base::StoreLittleEndian(vProbe.data() + 5, iChallenge);
		Output(vProbe.data(), static_cast<int>(vProbe.size()), m_pKcp.get(), this);
	}

	void ReceiveProbe(const char* pPayload)
	{
		const auto iChallenge = ::OI::Base::LoadLittleEndian<uint64_t>(pPayload + 5);
		if (pPayload[4] == m_iHello)
		{
			// 本端已就绪也要应答，对端先前的确认可能在路上丢失。
			SendProbe(m_iConfirm, iChallenge);
		}
		else if (pPayload[4] == m_iConfirm && m_iNextProbeMilliseconds && iChallenge == m_iChallenge && !Ready())
		{
			m_stSession.iPeerActive.store(::OI::Timer::SteadyMilliseconds(), std::memory_order_relaxed);
			m_bReady.store(true, std::memory_order_release);
		}
	}

	int32_t Submit(::OI::Base::Bytes& stMessage) override
	{
		if (stMessage.Size() > iMaxMessageBytes)
		{
			return OI_ERR_INVALID_ARGUMENT;
		}
		const size_t iCount = (stMessage.Size() + m_iSegmentBytes - 1) / m_iSegmentBytes;
		if (iCount > m_iMaxSegments - m_iSegments)
		{
			return OI_ERR_BUSY;
		}
		try
		{
			m_vPending.emplace_back(std::move(stMessage));
		}
		catch (...)
		{
			LOG_ERROR("KCP enqueue sid=%d bytes=%zu", m_stSession.GetSessionID(), stMessage.Size());
			return OI_ERR_FAIL;
		}
		m_iSegments += iCount;
		return OI_OK;
	}

	// 逐条交付完整消息。交付会调用业务代码，不能持会话锁，也不能在回调关闭后继续解码。
	void Deliver()
	{
		while (!m_stSession.IsClosed())
		{
			const int iSize = ikcp_peeksize(m_pKcp.get());
			if (iSize < 0)
			{
				return;
			}
			if (iSize == 0 || static_cast<size_t>(iSize) > iMaxMessageBytes || static_cast<size_t>(iSize) > m_stSession.ReceiveAllowance())
			{
				m_stSession.PassiveClose(EMSGSIZE);
				return;
			}
			::OI::Base::Bytes stMessage;
			stMessage.Reserve(iSize);
			if (ikcp_recv(m_pKcp.get(), stMessage.Begin(), iSize) != iSize)
			{
				m_stSession.PassiveClose(OI_ERR_PROTOCOL);
				return;
			}
			stMessage.Commit(iSize);
			m_stSession.SwapInBuff(stMessage);
		}
	}

	void Input(const ::OI::Base::Bytes& stPacket) override
	{
		if (!AcceptPacket(stPacket))
		{
			return;
		}
		const size_t iPayloadBytes = stPacket.Size() - m_iHeaderBytes - m_iTagBytes;
		if (iPayloadBytes == sizeof(uint32_t))
		{
			// 只有会话号的已认证包表示主动关闭。仅关闭这条可靠会话。
			m_stSession.PassiveClose(OI_ERR_CONNECT);
			return;
		}
		if (iPayloadBytes == m_iProbeBytes)
		{
			ReceiveProbe(stPacket.Data() + m_iHeaderBytes);
			return;
		}
		if (!Ready())
		{
			return;
		}
		// 在下一次 flush 之前限制待确认列表。丢弃过载包，交给对端按同一序号重传。
		if (m_pKcp->ackcount >= m_iMaxSegments)
		{
			return;
		}
		const int iBefore = ikcp_waitsnd(m_pKcp.get());
		const int iResult = ikcp_input(m_pKcp.get(), stPacket.Data() + m_iHeaderBytes, static_cast<long>(iPayloadBytes));
		if (iResult != 0)
		{
			LOG_ERROR("KCP input sid=%d code=%d", m_stSession.GetSessionID(), iResult);
			m_stSession.PassiveClose(OI_ERR_PROTOCOL);
			return;
		}
		m_stSession.iPeerActive.store(::OI::Timer::SteadyMilliseconds(), std::memory_order_relaxed);
		// 2.1.1 的 ackedlen 是本轮 input 因 ACK 或累计确认实际摘掉的净荷字节，不含包头与重传。
		const int iAcked = iBefore - ikcp_waitsnd(m_pKcp.get());
		if (iAcked > 0)
		{
			{
				::OI::Thread::MutexGuard stLock(m_stSession.stLocker);
				if (m_stSession.IsClosed())
				{
					return;
				}
				assert(static_cast<size_t>(iAcked) <= m_iSegments);
				m_iSegments -= static_cast<size_t>(iAcked);
			}
			// 回调可重入管理器。不可持会话锁反向等待管理器锁。
			m_stSession.OnBytesSend(m_pKcp->ackedlen);
		}
		Deliver();
	}

	void Update(uint64_t iNowMilliseconds) override
	{
		const uint64_t iLast = m_stSession.iPeerActive.load(std::memory_order_relaxed);
		if (iNowMilliseconds >= iLast && iNowMilliseconds - iLast >= m_stChannel.m_pSessionManager->IdleTimeoutMilliseconds())
		{
			m_stSession.PassiveClose(ETIMEDOUT);
			return;
		}
		if (!Ready())
		{
			if (iNowMilliseconds >= m_iNextProbeMilliseconds)
			{
				m_iNextProbeMilliseconds = iNowMilliseconds + m_iProbeIntervalMilliseconds;
				SendProbe(m_iHello, m_iChallenge);
			}
			if (m_iOutputError != OI_OK)
			{
				LOG_ERROR("KCP probe sid=%d code=%d", m_stSession.GetSessionID(), m_iOutputError);
				m_stSession.PassiveClose(m_iOutputError);
			}
			return;
		}
		// 限制单轮从等待队列取出的消息数，避免一个对端长期占住 poll。
		for (size_t iRound = 0; iRound < 128; ++iRound)
		{
			::OI::Base::Bytes stMessage;
			{
				::OI::Thread::MutexGuard stLock(m_stSession.stLocker);
				if (m_stSession.IsClosed())
				{
					return;
				}
				if (m_vPending.empty())
				{
					break;
				}
				stMessage.Swap(m_vPending.front());
				m_vPending.pop_front();
			}
			const int iBytes = static_cast<int>(stMessage.Size());
			const int iSent = ikcp_send(m_pKcp.get(), stMessage.Data(), iBytes);
			if (iSent != iBytes)
			{
				LOG_ERROR("KCP send sid=%d bytes=%d sent=%d", m_stSession.GetSessionID(), iBytes, iSent);
				m_stSession.PassiveClose(OI_ERR_FAIL);
				return;
			}
		}
		ikcp_update(m_pKcp.get(), static_cast<IUINT32>(iNowMilliseconds));
		if (m_iOutputError != OI_OK)
		{
			LOG_ERROR("KCP output sid=%d code=%d", m_stSession.GetSessionID(), m_iOutputError);
			m_stSession.PassiveClose(m_iOutputError);
		}
		else if (m_pKcp->state == static_cast<IUINT32>(-1))
		{
			m_stSession.PassiveClose(ETIMEDOUT);
		}
	}

	void SendClose() override
	{
		try
		{
			uint8_t vConversation[sizeof(uint32_t)];
			::OI::Base::StoreLittleEndian(vConversation, m_stTicket.iConversation);
			::OI::Base::Bytes stPacket;
			if (Encode(vConversation, sizeof(vConversation), stPacket))
			{
				m_stChannel.SendCloseDatagram(stPacket);
			}
		}
		catch (...)
		{
			LOG_ERROR("KCP close encode sid=%d", m_stSession.GetSessionID());
		}
	}

  public:
	Peer(UDP_Channel& stChannel, const KcpTicket& stTicket)
	    : m_stChannel(stChannel), m_stSession(*stChannel.pSession), m_stTicket(stTicket),
	      m_pKcp(ikcp_create(stTicket.iConversation, this), ikcp_release)
	{
	}

	~Peer() override
	{
		OPENSSL_cleanse(&m_stTicket, sizeof(m_stTicket));
	}

	bool Init()
	{
		if (!m_pKcp || RAND_bytes(reinterpret_cast<unsigned char*>(&m_iChallenge), sizeof(m_iChallenge)) != 1 ||
		    ikcp_setmtu(m_pKcp.get(), static_cast<int>(m_iMtu)) < 0 || m_pKcp->mss != m_iSegmentBytes)
		{
			return false;
		}
		// 消息模式，快速重传，保留拥塞控制。每个方向使用独立的认证密钥。
		ikcp_setoutput(m_pKcp.get(), Output);
		ikcp_nodelay(m_pKcp.get(), 1, 10, 2, 0);
		ikcp_wndsize(m_pKcp.get(), 128, 128);
		return true;
	}
};

int32_t SessionManager::EnableKcp(sid_t iSessionId, const KcpTicket& stTicket)
{
	const int32_t iThreadStatus = Poll::GetInstance().CheckThreadAccess("SessionManager::EnableKcp");
	if (iThreadStatus != OI_OK)
	{
		return iThreadStatus;
	}
	if (GetSessionType() != SESSION_TYPE_UDP || !ValidTicket(stTicket))
	{
		return OI_ERR_INVALID_ARGUMENT;
	}
	// 与 OpenPeer 一样先取对端锁。收包、sid 查找和发送分别在这三把锁下观察同一次升级。
	::OI::Thread::MutexGuard stPeerLock(m_stUdpPeerLock);
	if (!pUdpChannel || pUdpChannel->m_bStopping)
	{
		return OI_ERR_CONNECT;
	}
	::OI::Thread::MutexGuard stManagerLock(stLocker);
	auto it = mSessionMap.find(iSessionId);
	if (it == mSessionMap.end())
	{
		return OI_ERR_CONNECT;
	}
	Session* pPeer = it->second;
	::OI::Thread::MutexGuard stSessionLock(pPeer->stLocker);
	if (pPeer->IsClosed() || !pPeer->pChannel || pPeer->bPeerIdleExpired)
	{
		return OI_ERR_CONNECT;
	}
	if (!pPeer->stPeerAddr.IsValidAttr() || pPeer->stPeerAddr.IsUnspecified() || pPeer->stPeerAddr.Port() == 0 ||
	    pPeer->stPeerAddr.Family() != pUdpChannel->stSocket.GetAddr().Family())
	{
		return OI_ERR_INVALID_ARGUMENT;
	}
	auto* pChannel = static_cast<UDP_Channel*>(pPeer->pChannel);
	if (pChannel->m_pKcp)
	{
		return pChannel->m_pKcp->Matches(stTicket) ? OI_OK : OI_ERR_EXIST;
	}
	try
	{
		auto pKcp = std::make_unique<KCPSession::Peer>(*pChannel, stTicket);
		if (!pKcp->Init())
		{
			LOG_ERROR("KCP init sid=%d", iSessionId);
			return OI_ERR_FAIL;
		}
		if (!pUdpChannel->m_bKcpTicking)
		{
			pUdpChannel->StartKcpUpdates();
			pUdpChannel->m_bKcpTicking = true;
		}
		pUdpChannel->m_bKcpEnabled = true;
		pPeer->iPeerActive.store(::OI::Timer::SteadyMilliseconds(), std::memory_order_relaxed);
		pChannel->m_pKcp = std::move(pKcp);
	}
	catch (...)
	{
		LOG_ERROR("KCP enable sid=%d", iSessionId);
		return OI_ERR_FAIL;
	}
	return OI_OK;
}
}
