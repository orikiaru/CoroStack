#include "test_udp.h"
#include "oi_bytes_stream.h"
#include "oi_channel.h"
#include "oi_duration.h"
#include "oi_net_os.h"
#include "oi_poll.h"
#include "oi_rpcdata_udpechoreq.h"
#include "oi_rpcdata_udpechores.h"
#include "oi_rpcdata_udpnoteres.h"
#include "rpc_ids.h"
#include <array>
#include <cerrno>
#include <cstdio>
#include <string_view>

namespace
{
constexpr int32_t kCloseRequest = 91;
constexpr int32_t kTimeoutRequest = 92;
constexpr size_t kOrderedBytes = 900;

// 直接在交付点检查顺序。多个 RPC 任务在不同工人线程上的完成顺序不代表传输顺序。
class KcpProbePeer final : public ::OI::Rpc::ProtoSessionManager
{
	class ProbeSession final : public ::OI::Rpc::ProtoSession
	{
		KcpProbePeer& m_stOwner;

	  public:
		explicit ProbeSession(KcpProbePeer& stOwner)
		    : ProtoSession(&stOwner), m_stOwner(stOwner)
		{
		}

		void OnBytesSend(size_t iBytes) override
		{
			// 可重入关闭先清空额度，再让原发送完成通知返回。普通写出和可靠 ACK 都不能重复扣减。
			const bool bClose = m_stOwner.iCloseOnSend == GetSessionID() && iBytes == 8;
			if (bClose)
			{
				m_stOwner.iCloseResult = m_stOwner.CloseSession(GetSessionID());
			}
			ProtoSession::OnBytesSend(iBytes);
			if (bClose)
			{
				m_stOwner.iPendingAfterClose = PendingSendBytes();
			}
		}

		void OnDataIn() override
		{
			if (GetSessionID() == m_stOwner.iFinalSid && std::string_view(stInputBuffer.Data(), stInputBuffer.Size()) == "ackclose")
			{
				if (!m_stOwner.IsKcpReady(GetSessionID()))
				{
					++m_stOwner.iBad;
				}
				stInputBuffer.Clear();
				++m_stOwner.iFinalMessages;
				return;
			}
			if (stInputBuffer.Size() == ::OI::Net::KCPSession::iMaxMessageBytes)
			{
				const std::string sExpected(stInputBuffer.Size(), 'Z');
				if (!m_stOwner.IsKcpReady(GetSessionID()) || std::string_view(stInputBuffer.Data(), stInputBuffer.Size()) != sExpected)
				{
					++m_stOwner.iBad;
				}
				stInputBuffer.Clear();
				++m_stOwner.iMaximum;
				return;
			}
			if (stInputBuffer.Size() == kOrderedBytes && static_cast<unsigned char>(stInputBuffer.Data()[0]) >= 0xa1)
			{
				const int32_t iIndex = m_stOwner.iOrdered.load();
				const std::string sExpected(kOrderedBytes, static_cast<char>(0xa1 + iIndex));
				if (!m_stOwner.IsKcpReady(GetSessionID()) || iIndex >= 3 || std::string_view(stInputBuffer.Data(), stInputBuffer.Size()) != sExpected)
				{
					++m_stOwner.iBad;
				}
				stInputBuffer.Clear();
				++m_stOwner.iOrdered;
				return;
			}
			ProtoSession::OnDataIn();
		}
	};

	::OI::Net::Session* CloneSession() override
	{
		return new ProbeSession(*this);
	}

	void OnAddSession(::OI::Net::Session* pPeer) override
	{
		iLastOpened = pPeer->GetSessionID();
		++iOpened;
	}

	void OnDelSession(const ::OI::Net::Session* pPeer) override
	{
		iLastError = pPeer->GetError();
		iClosed = pPeer->GetSessionID();
	}

	void OnUdpDatagram(sid_t iSid, const ::OI::Base::Bytes& stPacket) override
	{
		const std::string_view sData(stPacket.Data(), stPacket.Size());
		if (sData == "shutdown" && iSid == iFinalSid)
		{
			++iFinalProbes;
			return;
		}
		if (iSid != iLastOpened)
		{
			++iBad;
			return;
		}
		if (sData == "ping")
		{
			++iProbes;
			if (SendUdpDatagram(iSid, ::OI::Base::Bytes("pong", 4)) != OI_OK)
			{
				++iBad;
			}
		}
		else if (sData == "pong")
		{
			++iReplies;
		}
		else
		{
			++iBad;
		}
	}

	::OI::Rpc::RpcTask HandleEcho(const ::OI::Rpc::RpcContext& stContext, const ::OI::RpcData::UdpEchoReq& stRequest, ::OI::RpcData::UdpEchoRes& stResponse)
	{
		if (IsKcpReady(stContext.iSessionId) != (stRequest.iSeq > 0))
		{
			++iBad;
			co_return OI_ERR_PROTOCOL;
		}
		if (stRequest.iSeq == kCloseRequest)
		{
			++iCloseCalls;
			if (CloseSession(stContext.iSessionId) != OI_OK)
			{
				++iBad;
			}
			co_return OI_OK;
		}
		if (stRequest.iSeq == kTimeoutRequest)
		{
			++iTimeoutCalls;
		}
		if (stRequest.iSeq > 0)
		{
			++iReliableCalls;
		}
		else
		{
			++iPlainCalls;
		}
		stResponse.iSeq = stRequest.iSeq;
		stResponse.sData = stRequest.sData;
		co_return OI_OK;
	}

	::OI::Rpc::RpcTask HandleNote(const ::OI::Rpc::RpcContext& stContext, const ::OI::RpcData::UdpNoteReq& stRequest)
	{
		if (!IsKcpReady(stContext.iSessionId) || stRequest.iSeq != 73)
		{
			++iBad;
		}
		++iNotes;
		co_return OI_OK;
	}

  public:
	std::atomic<int32_t> iOpened{0};
	std::atomic<sid_t> iLastOpened{INVALID_SID};
	std::atomic<sid_t> iCloseOnSend{INVALID_SID};
	std::atomic<int32_t> iCloseResult{OI_ERR_FAIL};
	std::atomic<size_t> iPendingAfterClose{SIZE_MAX};
	std::atomic<sid_t> iFinalSid{INVALID_SID};
	std::atomic<int32_t> iFinalProbes{0};
	std::atomic<int32_t> iFinalMessages{0};
	std::atomic<int32_t> iMaximum{0};
	std::atomic<int32_t> iProbes{0};
	std::atomic<int32_t> iReplies{0};
	std::atomic<int32_t> iReliableCalls{0};
	std::atomic<int32_t> iPlainCalls{0};
	std::atomic<int32_t> iCloseCalls{0};
	std::atomic<int32_t> iTimeoutCalls{0};
	std::atomic<int32_t> iNotes{0};
	std::atomic<int32_t> iOrdered{0};
	std::atomic<int32_t> iBad{0};
	std::atomic<sid_t> iClosed{INVALID_SID};
	std::atomic<int32_t> iLastError{0};

	void Configure()
	{
		DefaultInit("127.0.0.1", "0", ::OI::Net::SESSION_TYPE_UDP);
		iIdleTimeoutMilliseconds = 2400;
		RegisterRpcHandler(&KcpProbePeer::HandleEcho);
		RegisterNotifyHandler(&KcpProbePeer::HandleNote);
	}

	size_t Pending(sid_t iSid, size_t iLimit = 0)
	{
		::OI::Thread::MutexGuard stGuard(stLocker);
		auto it = mSessionMap.find(iSid);
		if (it == mSessionMap.end())
		{
			return SIZE_MAX;
		}
		if (iLimit)
		{
			it->second->SetSendQueueLimit(iLimit);
		}
		return it->second->PendingSendBytes();
	}

	OI::Coro::TaskResult<bool> Probe(sid_t iSid)
	{
		const int32_t iBefore = iReplies.load();
		const int32_t iCode = SendUdpDatagram(iSid, ::OI::Base::Bytes("ping", 4));
		if (iCode != OI_OK)
		{
			std::fprintf(stderr, "kcp raw ping sid=%d code=%d\n", iSid, iCode);
			co_return false;
		}
		const int64_t iDeadlineMilliseconds = ::OI::Timer::SteadyMilliseconds() + 1000;
		while (iReplies == iBefore && ::OI::Timer::SteadyMilliseconds() < iDeadlineMilliseconds)
		{
			co_await OI::Coro::yield(5);
		}
		co_return iReplies == iBefore + 1;
	}

	OI::Coro::TaskResult<bool> Echo(sid_t iSid, int32_t iSeq, std::string sData)
	{
		::OI::RpcData::UdpEchoReq stRequest;
		stRequest.iSeq = iSeq;
		stRequest.sData = std::move(sData);
		::OI::RpcData::UdpEchoRes stResponse;
		const int32_t iCode = co_await Call(iSid, stRequest, stResponse, ::OI::Timer::Seconds(6));
		if (iCode != OI_OK)
		{
			std::fprintf(stderr, "kcp echo sid=%d seq=%d code=%d\n", iSid, iSeq, iCode);
			co_return false;
		}
		const bool bEchoMatches = stResponse.iSeq == iSeq && stResponse.sData == stRequest.sData;
		co_return bEchoMatches;
	}

	OI::Coro::TaskResult<int32_t> Interrupted(sid_t iSid, int32_t iSeq)
	{
		::OI::RpcData::UdpEchoReq stRequest;
		stRequest.iSeq = iSeq;
		::OI::RpcData::UdpEchoRes stResponse;
		stResponse.iSeq = 4321;
		stResponse.sData = "untouched";
		const int32_t iCode = co_await Call(iSid, stRequest, stResponse, ::OI::Timer::Seconds(6));
		if (stResponse.iSeq != 4321 || stResponse.sData != "untouched")
		{
			++iBad;
		}
		co_return iCode;
	}
};

// 两个真实 UDP 绑定共用这一条故障链路。只有 poll 线程接触套接字和留存的数据报。
class KcpProbeLink final : public ::OI::Net::Channel
{
	::OI::Net::NetAddr m_stFirst;
	::OI::Net::NetAddr m_stSecond;
	std::string m_sOldPush;
	std::string m_sOldClose;
	std::string m_sHeld;

	void Forward(::OI::Net::NetAddr& stDestination, std::string_view sPacket)
	{
		const int32_t iSent = NetOs_SendTo(stSocket.GetSocket(), sPacket.data(), sPacket.size(), stDestination.NetAttrPtr(), stDestination.NetAttrLen());
		if (iSent != static_cast<int32_t>(sPacket.size()))
		{
			++iBad;
		}
	}

	void Route(bool bFirst, std::string_view sPacket)
	{
		auto& stDestination = bFirst ? m_stSecond : m_stFirst;
		constexpr std::string_view sPrefix("OIKCP\x01\x00\xff", 8);
		if (!sPacket.starts_with(sPrefix))
		{
			Forward(stDestination, sPacket);
			return;
		}
		// 16 字节包头 + 32 字节认证码；关闭、握手、KCP 段正文依次为 4、13、至少 24 字节。
		if (sPacket.size() > ::OI::Net::KCPSession::iMaxPacketBytes || (sPacket.size() != 52 && sPacket.size() != 61 && sPacket.size() < 72))
		{
			++iBad;
			return;
		}
		if (bBlackhole.load())
		{
			if (bFirst && sPacket.size() >= 72 && sPacket[20] == 81)
			{
				++iBlackholed;
			}
			return;
		}
		if (sPacket.size() == 61)
		{
			if (bFirst && sPacket[20] == 1)
			{
				++iHellos;
			}
			if (!bFirst && sPacket[20] == 2 && !bPassConfirm.load())
			{
				if (!iConfirmDropped)
				{
					std::string sCorrupt(sPacket);
					sCorrupt.back() ^= 1;
					Forward(stDestination, sCorrupt);
				}
				++iConfirmDropped;
				return;
			}
			Forward(stDestination, sPacket);
			return;
		}
		if (sPacket.size() == 52)
		{
			if (!bFirst)
			{
				m_sOldClose = sPacket;
				++iCloses;
			}
			Forward(stDestination, sPacket);
			return;
		}
		// 8 字节前缀、8 字节外层序号，KCP 的 cmd 和 sn 分别位于段内 4 和 12 字节处。
		const auto iCommand = static_cast<unsigned char>(sPacket[20]);
		const uint32_t iNumber = ::OI::Base::LoadLittleEndian<uint32_t>(sPacket.data() + 28);
		if (bFirst && iCommand == 81)
		{
			++iPushes;
			if (!bPassConfirm.load())
			{
				++iBad;
			}
		}
		if (bReplay.load() && bFirst && iCommand == 81 && !bReplayed.load())
		{
			// 新一代用同一个 conv，只换密钥。重放旧的首包和关闭包必须都无效。
			if (m_sOldPush.empty() || m_sOldClose.empty())
			{
				++iBad;
			}
			else
			{
				Forward(m_stSecond, m_sOldPush);
				Forward(m_stFirst, m_sOldClose);
				bReplayed = true;
			}
		}
		if (bReordered.load())
		{
			Forward(stDestination, sPacket);
			return;
		}
		if (bFirst && iCommand == 81)
		{
			if (!bPass.load())
			{
				if (m_sOldPush.empty())
				{
					m_sOldPush = sPacket;
					std::string sCorrupt(sPacket);
					sCorrupt.back() ^= 1;
					Forward(stDestination, sCorrupt);
				}
				++iDropped;
				return;
			}
			if (iNumber == 0)
			{
				++iResent;
			}
			if (iNumber == 1)
			{
				m_sHeld = sPacket;
				return;
			}
			if (iNumber == 2 && !m_sHeld.empty())
			{
				Forward(stDestination, sPacket);
				Forward(stDestination, sPacket);
				Forward(stDestination, m_sHeld);
				m_sHeld.clear();
				bReordered = true;
				return;
			}
		}
		if (!bFirst && iCommand == 82 && !bAckDropped.exchange(true))
		{
			return;
		}
		Forward(stDestination, sPacket);
	}

	void DataIn() override
	{
		std::array<char, 65536> vBuffer;
		for (int32_t iRound = 0; iRound < 64; ++iRound)
		{
			sockaddr_storage stFrom{};
			socklen_t iLength = sizeof(stFrom);
			const int32_t iRead = NetOs_RecvFrom(stSocket.GetSocket(), vBuffer.data(), vBuffer.size(), reinterpret_cast<sockaddr*>(&stFrom), &iLength);
			if (iRead < 0)
			{
				if (errno == EINTR)
				{
					continue;
				}
				if (errno != EWOULDBLOCK && errno != EAGAIN)
				{
					++iBad;
				}
				return;
			}
			::OI::Net::NetAddr stSource;
			if (!stSource.Init(reinterpret_cast<sockaddr*>(&stFrom), iLength) ||
			    (stSource.Port() != m_stFirst.Port() && stSource.Port() != m_stSecond.Port()))
			{
				++iBad;
				continue;
			}
			Route(stSource.Port() == m_stFirst.Port(), std::string_view(vBuffer.data(), static_cast<size_t>(iRead)));
		}
	}
	void DataOut() override
	{
	}
	bool TryClose() override
	{
		return false;
	}

  public:
	std::atomic<bool> bPassConfirm{false};
	std::atomic<int32_t> iHellos{0};
	std::atomic<int32_t> iConfirmDropped{0};
	std::atomic<int32_t> iPushes{0};
	std::atomic<bool> bPass{false};
	std::atomic<bool> bAckDropped{false};
	std::atomic<bool> bReordered{false};
	std::atomic<bool> bReplay{false};
	std::atomic<bool> bReplayed{false};
	std::atomic<bool> bBlackhole{false};
	std::atomic<int32_t> iDropped{0};
	std::atomic<int32_t> iResent{0};
	std::atomic<int32_t> iBlackholed{0};
	std::atomic<int32_t> iCloses{0};
	std::atomic<int32_t> iBad{0};

	KcpProbeLink()
	    : Channel(::OI::Net::NetSocket{}, nullptr)
	{
	}

	bool Start(uint16_t iFirst, uint16_t iSecond, std::string& sPort)
	{
		::OI::Net::NetAddr stLocal;
		if (!iFirst || !iSecond || iFirst == iSecond || !m_stFirst.Init("127.0.0.1", std::to_string(iFirst)) ||
		    !m_stSecond.Init("127.0.0.1", std::to_string(iSecond)) || !stLocal.Init("127.0.0.1", "0"))
		{
			return false;
		}
		const net_socket_t iDescriptor = NetOs_CreateUdp4(true);
		if (iDescriptor == INVALID_SOCKET_ID)
		{
			return false;
		}
		stSocket.Attach(iDescriptor);
		sockaddr_storage stBound{};
		socklen_t iLength = sizeof(stBound);
		if (NetOs_BindDatagram(iDescriptor, stLocal.NetAttrPtr(), stLocal.NetAttrLen()) != 0 ||
		    NetOs_GetSockName(iDescriptor, reinterpret_cast<sockaddr*>(&stBound), &iLength) != 0 ||
		    !stLocal.Init(reinterpret_cast<sockaddr*>(&stBound), iLength) || stLocal.Port() == 0)
		{
			return false;
		}
		sPort = std::to_string(stLocal.Port());
		return ::OI::Net::Poll::GetInstance().IOEventRegister(this, true, false) == OI_OK;
	}
};

class KcpProbe
{
	KcpProbePeer m_stFirst;
	KcpProbePeer m_stSecond;
	::OI::Net::KcpTicket m_stLeft;
	::OI::Net::KcpTicket m_stRight;
	std::string m_sPort;
	sid_t m_iFirst = INVALID_SID;
	sid_t m_iSecond = INVALID_SID;

	bool Open()
	{
		if (m_stFirst.OpenPeer("127.0.0.1", m_sPort, m_iFirst) != OI_OK ||
		    m_stSecond.OpenPeer("127.0.0.1", m_sPort, m_iSecond) != OI_OK)
		{
			return false;
		}
		::OI::Net::NetAddr stAddress;
		return !m_stFirst.IsKcpReady(m_iFirst) && !m_stSecond.IsKcpReady(m_iSecond) &&
		       m_stFirst.GetPeerAddr(m_iFirst, stAddress) == OI_OK && std::to_string(stAddress.Port()) == m_sPort;
	}

	bool Enable()
	{
		return m_stFirst.EnableKcp(m_iFirst, m_stLeft) == OI_OK && m_stSecond.EnableKcp(m_iSecond, m_stRight) == OI_OK;
	}

	OI::Coro::TaskResult<bool> CheckOpen()
	{
		if (!Open() || m_stFirst.EnableKcp(m_iFirst, {}) != OI_ERR_INVALID_ARGUMENT || m_stFirst.IsKcpReady(m_iFirst))
		{
			co_return false;
		}
		const bool bPlain = co_await m_stFirst.Echo(m_iFirst, -1, "udp before upgrade");
		if (!bPlain || !Enable() || m_stFirst.EnableKcp(m_iFirst, m_stRight) != OI_ERR_EXIST ||
		    m_stFirst.EnableKcp(m_iFirst, m_stLeft) != OI_OK)
		{
			co_return false;
		}
		sid_t iFirst = INVALID_SID;
		sid_t iSecond = INVALID_SID;
		const bool bSame = m_stFirst.OpenPeer("127.0.0.1", m_sPort, iFirst) == OI_OK &&
		                   m_stSecond.OpenPeer("127.0.0.1", m_sPort, iSecond) == OI_OK && iFirst == m_iFirst && iSecond == m_iSecond;
		std::printf("kcp upgrade plain=%d same_sid=%d opened=%d/%d\n", bPlain, bSame, m_stFirst.iOpened.load(), m_stSecond.iOpened.load());
		const bool bSingleSession = bSame && m_stFirst.iOpened == 1 && m_stSecond.iOpened == 1;
		co_return bSingleSession;
	}

	OI::Coro::TaskResult<bool> CheckOrder(KcpProbeLink& stLink)
	{
		constexpr size_t iBudget = 3 * kOrderedBytes;
		if (m_stFirst.Pending(m_iFirst, iBudget) != 0)
		{
			co_return false;
		}
		for (int32_t iIndex = 0; iIndex < 3; ++iIndex)
		{
			const std::string sData(kOrderedBytes, static_cast<char>(0xa1 + iIndex));
			const ::OI::Base::Bytes stData(sData.data(), sData.size());
			if (m_stFirst.SendBytes(m_iFirst, stData) != OI_OK)
			{
				co_return false;
			}
		}
		const int64_t iConfirmDeadlineMilliseconds = ::OI::Timer::SteadyMilliseconds() + 1500;
		while ((stLink.iConfirmDropped < 2 || !m_stSecond.IsKcpReady(m_iSecond)) && ::OI::Timer::SteadyMilliseconds() < iConfirmDeadlineMilliseconds)
		{
			co_await OI::Coro::yield(5);
		}
		const bool bHeld = !m_stFirst.IsKcpReady(m_iFirst) && m_stSecond.IsKcpReady(m_iSecond) && stLink.iPushes == 0 &&
		                   m_stFirst.Pending(m_iFirst) == iBudget && m_stSecond.iOrdered == 0;
		std::printf("kcp handshake dropped=%d hellos=%d held=%d\n", stLink.iConfirmDropped.load(), stLink.iHellos.load(), bHeld);
		if (!bHeld || stLink.iConfirmDropped < 2 || stLink.iHellos < 2)
		{
			co_return false;
		}
		stLink.bPassConfirm = true;
		const int64_t iFirstDeadlineMilliseconds = ::OI::Timer::SteadyMilliseconds() + 1200;
		while (!stLink.iDropped && ::OI::Timer::SteadyMilliseconds() < iFirstDeadlineMilliseconds)
		{
			co_await OI::Coro::yield(5);
		}
		const int32_t iBusy = m_stFirst.SendBytes(m_iFirst, ::OI::Base::Bytes("x", 1));
		const size_t iBeforeProbe = m_stFirst.Pending(m_iFirst, iBudget + 64);
		// 篡改包先于普通探测到达。探测完成后，三条可靠消息应仍未交付、未退额度。
		const bool bPlain = co_await m_stFirst.Probe(m_iFirst);
		if (!bPlain || !stLink.iDropped || m_stSecond.iOrdered || !m_stFirst.IsKcpReady(m_iFirst) ||
		    iBeforeProbe != iBudget || m_stFirst.Pending(m_iFirst) != iBudget || iBusy != OI_ERR_BUSY)
		{
			std::fprintf(stderr, "kcp before ack plain=%d dropped=%d delivered=%d pending=%zu busy=%d\n", bPlain, stLink.iDropped.load(),
			    m_stSecond.iOrdered.load(), m_stFirst.Pending(m_iFirst), iBusy);
			co_return false;
		}
		stLink.bPass = true;
		const int64_t iDeadlineMilliseconds = ::OI::Timer::SteadyMilliseconds() + 4500;
		while ((m_stSecond.iOrdered < 3 || m_stFirst.Pending(m_iFirst) != 0) && ::OI::Timer::SteadyMilliseconds() < iDeadlineMilliseconds)
		{
			co_await OI::Coro::yield(5);
		}
		const size_t iPending = m_stFirst.Pending(m_iFirst, 256 * 1024);
		std::printf("kcp loss data=%d ack=%d resent=%d reorder=%d ordered=%d busy=%d pending=%zu bad=%d\n",
		    stLink.iDropped.load(), stLink.bAckDropped.load(), stLink.iResent.load(), stLink.bReordered.load(),
		    m_stSecond.iOrdered.load(), iBusy, iPending, m_stSecond.iBad.load() + stLink.iBad.load());
		const bool bOrderCorrect = stLink.bAckDropped && stLink.iResent >= 2 && stLink.bReordered && m_stSecond.iOrdered == 3 && iPending == 0 &&
		                           !m_stSecond.iBad && !stLink.iBad;
		co_return bOrderCorrect;
	}

	OI::Coro::TaskResult<bool> CheckExchange()
	{
		const std::string sOversize(::OI::Net::KCPSession::iMaxMessageBytes + 1, 'x');
		const ::OI::Base::Bytes stOver(sOversize.data(), sOversize.size());
		if (m_stFirst.SendBytes(m_iFirst, ::OI::Base::Bytes{}) != OI_ERR_INVALID_ARGUMENT)
		{
			co_return false;
		}
		const int32_t iOver = m_stFirst.SendBytes(m_iFirst, stOver);
		if (iOver != OI_ERR_INVALID_ARGUMENT || m_stFirst.Pending(m_iFirst) != 0)
		{
			co_return false;
		}
		std::string sBody(80000, '\0');
		for (size_t iIndex = 0; iIndex < sBody.size(); ++iIndex)
		{
			sBody[iIndex] = static_cast<char>(iIndex % 251);
		}
		const bool bLarge = co_await m_stFirst.Echo(m_iFirst, 11, std::move(sBody));
		const bool bReverse = co_await m_stSecond.Echo(m_iSecond, 12, "reverse");
		::OI::RpcData::UdpNoteReq stNote;
		stNote.iSeq = 73;
		const int32_t iNote = m_stFirst.Notify(m_iFirst, stNote);
		const int64_t iDeadlineMilliseconds = ::OI::Timer::SteadyMilliseconds() + 1600;
		while ((!m_stSecond.iNotes || m_stFirst.Pending(m_iFirst) || m_stSecond.Pending(m_iSecond)) &&
		       ::OI::Timer::SteadyMilliseconds() < iDeadlineMilliseconds)
		{
			co_await OI::Coro::yield(5);
		}
		std::printf("kcp exchange large=%d reverse=%d over=%d notify=%d received=%d pending=%zu/%zu\n",
		    bLarge, bReverse, iOver, iNote, m_stSecond.iNotes.load(), m_stFirst.Pending(m_iFirst), m_stSecond.Pending(m_iSecond));
		const bool bExchangeComplete = bLarge && bReverse && iNote == OI_OK && m_stSecond.iNotes == 1 && m_stFirst.Pending(m_iFirst) == 0 &&
		                               m_stSecond.Pending(m_iSecond) == 0 && m_stFirst.iReliableCalls == 1 && m_stSecond.iReliableCalls == 1;
		co_return bExchangeComplete;
	}

	OI::Coro::TaskResult<bool> WaitReleased()
	{
		const int64_t iDeadlineMilliseconds = ::OI::Timer::SteadyMilliseconds() + 1200;
		while ((m_stFirst.iClosed != m_iFirst || m_stSecond.iClosed != m_iSecond) && ::OI::Timer::SteadyMilliseconds() < iDeadlineMilliseconds)
		{
			co_await OI::Coro::yield(5);
		}
		const ::OI::Base::Bytes stData("x", 1);
		const bool bDetached = m_stFirst.iClosed == m_iFirst && m_stSecond.iClosed == m_iSecond && !m_stFirst.IsKcpReady(m_iFirst) &&
		                       !m_stSecond.IsKcpReady(m_iSecond) && m_stFirst.SendBytes(m_iFirst, stData) == OI_ERR_CONNECT &&
		                       m_stFirst.SendUdpDatagram(m_iFirst, stData) == OI_ERR_CONNECT && m_stFirst.EnableKcp(m_iFirst, m_stLeft) == OI_ERR_CONNECT;
		co_return bDetached;
	}

	OI::Coro::TaskResult<bool> CheckClose(KcpProbeLink& stLink)
	{
		const int32_t iClosed = co_await m_stFirst.Interrupted(m_iFirst, kCloseRequest);
		const bool bReleased = co_await WaitReleased();
		const sid_t iOldFirst = m_iFirst;
		const sid_t iOldSecond = m_iSecond;
		if (!bReleased || !Open() || m_iFirst == iOldFirst || m_iSecond == iOldSecond)
		{
			co_return false;
		}
		const bool bPlain = co_await m_stSecond.Echo(m_iSecond, -2, "plain after close");
		std::printf("kcp close code=%d calls=%d wire=%d released=%d plain=%d errors=%d/%d\n", iClosed, m_stSecond.iCloseCalls.load(),
		    stLink.iCloses.load(), bReleased, bPlain, m_stFirst.iLastError.load(), m_stSecond.iLastError.load());
		if (iClosed != OI_ERR_CONNECT || !bPlain || stLink.iCloses != 1 || m_stSecond.iCloseCalls != 1 ||
		    m_stFirst.iLastError != OI_ERR_CONNECT || m_stSecond.iLastError != SESSION_MANAGER_NORMAL_CLOSE)
		{
			co_return false;
		}
		const uint32_t iConversation = m_stLeft.iConversation;
		if (::OI::Net::KCPSession::CreatePair(m_stLeft, m_stRight) != OI_OK)
		{
			co_return false;
		}
		m_stLeft.iConversation = iConversation;
		m_stRight.iConversation = iConversation;
		if (!Enable())
		{
			co_return false;
		}
		stLink.bReplay = true;
		const bool bReopened = co_await m_stFirst.Echo(m_iFirst, 13, "fresh generation");
		const bool bReplayIgnored = bReopened && stLink.bReplayed && m_stSecond.iOrdered == 3 && m_stSecond.iReliableCalls == 2;
		co_return bReplayIgnored;
	}

	OI::Coro::TaskResult<bool> CheckTimeout(KcpProbeLink& stLink)
	{
		stLink.bBlackhole = true;
		auto stWaiting = m_stFirst.Interrupted(m_iFirst, kTimeoutRequest);
		const int64_t iDeadlineMilliseconds = ::OI::Timer::SteadyMilliseconds() + 1500;
		while (stLink.iBlackholed < 2 && ::OI::Timer::SteadyMilliseconds() < iDeadlineMilliseconds)
		{
			co_await OI::Coro::yield(10);
		}
		const bool bDuring = co_await m_stFirst.Probe(m_iFirst);
		const int32_t iCode = co_await stWaiting;
		const bool bReleased = co_await WaitReleased();
		if (!bReleased || !Open())
		{
			co_return false;
		}
		const bool bAfter = co_await m_stFirst.Echo(m_iFirst, -4, "plain after timeout");
		const bool bTimeout = m_stFirst.iLastError == ETIMEDOUT && m_stSecond.iLastError == ETIMEDOUT;
		std::printf("kcp timeout code=%d timeout=%d dropped=%d calls=%d released=%d plain=%d/%d replay=%d\n", iCode, bTimeout,
		    stLink.iBlackholed.load(), m_stSecond.iTimeoutCalls.load(), bReleased, bDuring, bAfter, stLink.bReplayed.load());
		const bool bTimedOut = iCode == OI_ERR_CONNECT && bTimeout && stLink.iBlackholed >= 2 && !m_stSecond.iTimeoutCalls && bReleased && bDuring && bAfter;
		co_return bTimedOut;
	}

	OI::Coro::TaskResult<bool> CheckWrongTicket(KcpProbeLink& stLink)
	{
		const int32_t iHellos = stLink.iHellos.load();
		const int32_t iPushes = stLink.iPushes.load();
		stLink.bBlackhole = false;
		// 两端故意拿同一方向的票据。网络已经恢复，只有认证阻止其进入就绪状态。
		if (::OI::Net::KCPSession::CreatePair(m_stLeft, m_stRight) != OI_OK ||
		    m_stFirst.EnableKcp(m_iFirst, m_stLeft) != OI_OK || m_stSecond.EnableKcp(m_iSecond, m_stLeft) != OI_OK)
		{
			co_return false;
		}
		const int32_t iCode = co_await m_stFirst.Interrupted(m_iFirst, kTimeoutRequest);
		const bool bReleased = co_await WaitReleased();
		const bool bTimeout = m_stFirst.iLastError == ETIMEDOUT && m_stSecond.iLastError == ETIMEDOUT;
		const int32_t iProbes = stLink.iHellos.load() - iHellos;
		const int32_t iData = stLink.iPushes.load() - iPushes;
		std::printf("kcp wrong ticket code=%d probes=%d data=%d calls=%d timeout=%d released=%d\n", iCode, iProbes, iData,
		    m_stSecond.iTimeoutCalls.load(), bTimeout, bReleased);
		const bool bRejected = iCode == OI_ERR_CONNECT && iProbes >= 2 && iData == 0 && !m_stSecond.iTimeoutCalls && bReleased && bTimeout;
		co_return bRejected;
	}

	OI::Coro::TaskResult<bool> CheckAckClose(size_t iPlainPending)
	{
		// 同一地址的普通回声已返回。升级后只发一条八字节消息，确认通知必须对应这条消息。
		if (::OI::Net::KCPSession::CreatePair(m_stLeft, m_stRight) != OI_OK || !Enable())
		{
			co_return false;
		}
		m_stFirst.iCloseResult = OI_ERR_FAIL;
		m_stFirst.iPendingAfterClose = SIZE_MAX;
		m_stSecond.iFinalSid = m_iSecond;
		m_stFirst.iCloseOnSend = m_iFirst;
		const int32_t iSend = m_stFirst.SendBytes(m_iFirst, ::OI::Base::Bytes("ackclose", 8));
		const bool bReleased = co_await WaitReleased();
		const bool bClosed = m_stFirst.iLastError == SESSION_MANAGER_NORMAL_CLOSE && m_stSecond.iLastError == OI_ERR_CONNECT;
		const size_t iAckPending = m_stFirst.iPendingAfterClose.load();
		std::printf("kcp callback close plain_pending=%zu ack_pending=%zu callback=%d delivered=%d released=%d\n", iPlainPending, iAckPending,
		    m_stFirst.iCloseResult.load(), m_stSecond.iFinalMessages.load(), bReleased);
		const bool bPassed = iSend == OI_OK && bReleased && bClosed && m_stFirst.iCloseResult == OI_OK &&
		                     m_stSecond.iFinalMessages == 1 && iPlainPending == 0 && iAckPending == 0;
		co_return bPassed;
	}

	OI::Coro::TaskResult<bool> CheckDirect()
	{
		// 最后去掉故障链路，两端沿用自己的本地端口，直接经 UDP 确认再收发。
		if (::OI::Net::KCPSession::CreatePair(m_stLeft, m_stRight) != OI_OK ||
		    m_stFirst.OpenPeer("127.0.0.1", std::to_string(m_stSecond.LocalPort()), m_iFirst) != OI_OK ||
		    m_stSecond.OpenPeer("127.0.0.1", std::to_string(m_stFirst.LocalPort()), m_iSecond) != OI_OK || !Enable())
		{
			co_return false;
		}
		const bool bEcho = co_await m_stSecond.Echo(m_iSecond, 14, "direct");
		const std::string sMaximum(::OI::Net::KCPSession::iMaxMessageBytes, 'Z');
		const ::OI::Base::Bytes stMaximum(sMaximum.data(), sMaximum.size());
		if (!bEcho || m_stSecond.SendBytes(m_iSecond, stMaximum) != OI_OK)
		{
			co_return false;
		}
		const int64_t iDeadlineMilliseconds = ::OI::Timer::SteadyMilliseconds() + 4500;
		while ((!m_stFirst.iMaximum || m_stFirst.Pending(m_iFirst) || m_stSecond.Pending(m_iSecond)) &&
		       ::OI::Timer::SteadyMilliseconds() < iDeadlineMilliseconds)
		{
			co_await OI::Coro::yield(5);
		}
		if (m_stFirst.iMaximum != 1 || m_stFirst.Pending(m_iFirst) || m_stSecond.Pending(m_iSecond))
		{
			co_return false;
		}
		// 同一张表中再保留一个不升级的地址，关闭可靠会话不能让它停发或切换协议。
		sid_t iPlainFirst = INVALID_SID;
		sid_t iPlainSecond = INVALID_SID;
		if (m_stFirst.OpenPeer("127.0.0.1", m_sPort, iPlainFirst) != OI_OK ||
		    m_stSecond.OpenPeer("127.0.0.1", m_sPort, iPlainSecond) != OI_OK || iPlainFirst == m_iFirst || iPlainSecond == m_iSecond)
		{
			co_return false;
		}
		const bool bBefore = co_await m_stFirst.Echo(iPlainFirst, -5, "independent peer");
		if (!bBefore || m_stFirst.IsKcpReady(iPlainFirst) || !m_stFirst.IsKcpReady(m_iFirst))
		{
			co_return false;
		}
		m_stSecond.iFinalSid = m_iSecond;
		m_stFirst.iCloseOnSend = m_iFirst;
		const int32_t iSend = m_stFirst.SendUdpDatagram(m_iFirst, ::OI::Base::Bytes("shutdown", 8));
		const bool bReleased = co_await WaitReleased();
		const bool bAfter = co_await m_stFirst.Echo(iPlainFirst, -6, "after close");
		const bool bClosed = m_stFirst.iLastError == SESSION_MANAGER_NORMAL_CLOSE && m_stSecond.iLastError == OI_ERR_CONNECT;
		std::printf("kcp boundary max=%d callback=%d delivered=%d released=%d other=%d/%d\n", m_stFirst.iMaximum.load(),
		    m_stFirst.iCloseResult.load(), m_stSecond.iFinalProbes.load(), bReleased, bBefore, bAfter);
		if (iSend != OI_OK || m_stFirst.iCloseResult != OI_OK || !bReleased || !bClosed || m_stSecond.iFinalProbes != 1 || !bAfter)
		{
			co_return false;
		}
		m_iFirst = iPlainFirst;
		m_iSecond = iPlainSecond;
		co_return co_await CheckAckClose(m_stFirst.iPendingAfterClose.load());
	}

	OI::Coro::TaskResult<int> Exercise(KcpProbeLink& stLink)
	{
		const bool bOpen = co_await CheckOpen();
		if (!bOpen)
		{
			std::fprintf(stderr, "kcp open failed\n");
			co_return 1;
		}
		const bool bOrdered = co_await CheckOrder(stLink);
		if (!bOrdered)
		{
			std::fprintf(stderr, "kcp order failed\n");
			co_return 1;
		}
		const bool bExchange = co_await CheckExchange();
		if (!bExchange)
		{
			std::fprintf(stderr, "kcp exchange failed\n");
			co_return 1;
		}
		const bool bClose = co_await CheckClose(stLink);
		if (!bClose)
		{
			std::fprintf(stderr, "kcp close or reopen failed\n");
			co_return 1;
		}
		const bool bTimeout = co_await CheckTimeout(stLink);
		if (!bTimeout)
		{
			std::fprintf(stderr, "kcp timeout failed\n");
			co_return 1;
		}
		const bool bWrongTicket = co_await CheckWrongTicket(stLink);
		if (!bWrongTicket)
		{
			std::fprintf(stderr, "kcp wrong ticket failed\n");
			co_return 1;
		}
		const bool bDirect = co_await CheckDirect();
		const bool bCounts = m_stFirst.iOpened == 5 && m_stSecond.iOpened == 5 && m_stFirst.iReplies == 2 && m_stSecond.iProbes == 2 &&
		                     m_stFirst.iPlainCalls == 1 && m_stSecond.iPlainCalls == 4 && m_stFirst.iReliableCalls == 2 &&
		                     m_stSecond.iReliableCalls == 2 && m_stSecond.iOrdered == 3 && m_stSecond.iNotes == 1;
		const int32_t iBad = m_stFirst.iBad + m_stSecond.iBad + stLink.iBad + !bDirect + !bCounts;
		std::printf("kcp done direct=%d opened=%d/%d probes=%d/%d bad=%d\n", bDirect, m_stFirst.iOpened.load(), m_stSecond.iOpened.load(),
		    m_stFirst.iReplies.load(), m_stSecond.iProbes.load(), iBad);
		co_return iBad;
	}

  public:
	OI::Coro::TaskResult<int> Run()
	{
		m_stFirst.Configure();
		m_stSecond.Configure();
		if (::OI::Net::KCPSession::CreatePair(m_stLeft, m_stLeft) != OI_ERR_INVALID_ARGUMENT ||
		    ::OI::Net::KCPSession::CreatePair(m_stLeft, m_stRight) != OI_OK ||
		    m_stFirst.EnableKcp(12345, m_stLeft) != OI_ERR_CONNECT)
		{
			std::fprintf(stderr, "kcp ticket or unbound open failed\n");
			co_return 1;
		}
		const int32_t iFirstStart = co_await m_stFirst.StartClient();
		const int32_t iSecondStart = co_await m_stSecond.StartClient();
		KcpProbeLink stLink;
		if (iFirstStart != OI_OK || iSecondStart != OI_OK || !stLink.Start(m_stFirst.LocalPort(), m_stSecond.LocalPort(), m_sPort))
		{
			std::fprintf(stderr, "kcp start first=%d second=%d\n", iFirstStart, iSecondStart);
			co_return 1;
		}
		// 在派生对象开始析构前等待 poll 解除登记；即使中途失败也不会借用已销毁的链路。
		auto fnUnregister = [](KcpProbeLink* pLink)
		{
			::OI::Net::Poll::GetInstance().IOEventUnRegister(pLink);
		};
		std::unique_ptr<KcpProbeLink, decltype(fnUnregister)> pRegistration(&stLink, fnUnregister);
		const int iBad = co_await Exercise(stLink);
		co_return iBad;
	}
};
}

OI::Coro::TaskResult<int> TestUdp::CheckKcp()
{
	static KcpProbe stProbe;
	return stProbe.Run();
}
