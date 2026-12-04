/*
The MIT License
Copyright (c) 2019 Lehrstuhl Informatik 11 - RWTH Aachen University
Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:
The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.
THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE

This file is part of embeddedRTPS.

Author: i11 - Embedded Software, RWTH Aachen University
*/

#include "rtps/entities/Participant.h"

#include "rtps/entities/Reader.h"
#include "rtps/entities/Writer.h"
#include "rtps/common/Locator.h"
#include "rtps/messages/MessageReceiver.h"
#include "rtps/utils/Log.h"

#if PARTICIPANT_VERBOSE && RTPS_GLOBAL_VERBOSE
#define PARTICIPANT_LOG(...)  \
  if (true)                   \
  {                           \
    printf("[Participant] "); \
    printf(__VA_ARGS__);      \
    printf("\n");             \
  }
#else
#define PARTICIPANT_LOG(...) //
#endif

using rtps::Participant;

Participant::Participant()
    : m_guidPrefix(GUIDPREFIX_UNKNOWN), m_participantId(PARTICIPANT_ID_INVALID),
      m_receiver(this)
{
  if (sys_mutex_new(&m_mutex) != ERR_OK)
  {
    while (1)
      ;
  }
}
Participant::Participant(const GuidPrefix_t &guidPrefix,
                         ParticipantId_t participantId)
    : m_guidPrefix(guidPrefix), m_participantId(participantId),
      m_receiver(this)
{
  if (sys_mutex_new(&m_mutex) != ERR_OK)
  {
    while (1)
      ;
  }
}

Participant::~Participant() { m_spdpAgent.stop(); }

void Participant::reuse(const GuidPrefix_t &guidPrefix,
                        ParticipantId_t participantId)
{
  m_guidPrefix = guidPrefix;
  m_participantId = participantId;
}

bool Participant::isValid()
{
  return m_participantId != PARTICIPANT_ID_INVALID;
}

std::array<uint8_t, 3> Participant::getNextUserEntityKey()
{
  const auto result = m_nextUserEntityId;

  ++m_nextUserEntityId[2];
  if (m_nextUserEntityId[2] == 0)
  {
    ++m_nextUserEntityId[1];
    if (m_nextUserEntityId[1] == 0)
    {
      ++m_nextUserEntityId[0];
    }
  }
  return result;
}

bool Participant::registerOnNewPublisherMatchedCallback(
    void (*callback)(void *arg), void *args)
{
  if (!m_hasBuilInEndpoints)
  {
    return false;
  }

  m_sedpAgent.registerOnNewPublisherMatchedCallback(callback, args);
  return true;
}

bool Participant::registerOnNewSubscriberMatchedCallback(
    void (*callback)(void *arg), void *args)
{
  if (!m_hasBuilInEndpoints)
  {
    return false;
  }

  m_sedpAgent.registerOnNewSubscriberMatchedCallback(callback, args);
  return true;
}
// m_writersの配列にポインターを追加して、EDPを動作させてそう
rtps::Writer *Participant::addWriter(Writer *pWriter)
{
  if (pWriter != nullptr && m_numWriters != m_writers.size())
  {
    // m_writersの配列にポインターがさすwriterの情報を取得  topicNameとtype, reliabilityKindを表示
    PARTICIPANT_LOG("Adding writer topic_name:%s | type_name:%s\n ", pWriter->m_attributes.topicName, pWriter->m_attributes.typeName);

    m_writers[m_numWriters++] = pWriter;
    if (m_hasBuilInEndpoints)
    {
      m_sedpAgent.addWriter(*pWriter); // EDPを動作させてそう
    }
    return pWriter;
  }
  else
  {
    // 失敗した場合
    PARTICIPANT_LOG("fail to Adding writer topic_name:%s | type_name:%s\n ", pWriter->m_attributes.topicName, pWriter->m_attributes.typeName);
    return nullptr;
  }
}

bool Participant::isWritersFull() { return m_numWriters == m_writers.size(); }

rtps::Reader *Participant::addReader(Reader *pReader)
{
  if (pReader != nullptr && m_numReaders != m_readers.size())
  {
    PARTICIPANT_LOG("Adding reader topic_name:%s | type_name:%s\n ", pReader->m_attributes.topicName, pReader->m_attributes.typeName);
    m_readers[m_numReaders++] = pReader;
    if (m_hasBuilInEndpoints)
    {
      m_sedpAgent.addReader(*pReader);
    }
    return pReader;
  }
  else
  {
    return nullptr;
  }
}

bool Participant::isReadersFull() { return m_numReaders == m_readers.size(); }

rtps::Writer *Participant::getWriter(EntityId_t id) const
{
  for (uint8_t i = 0; i < m_numWriters; ++i)
  {
    if (m_writers[i]->m_attributes.endpointGuid.entityId == id)
    {
      return m_writers[i];
    }
  }
  return nullptr;
}

rtps::Reader *Participant::getReader(EntityId_t id) const
{
  for (uint8_t i = 0; i < m_numReaders; ++i)
  {
    if (m_readers[i]->m_attributes.endpointGuid.entityId == id)
    {
      return m_readers[i];
    }
  }
  return nullptr;
}

rtps::Reader *Participant::getReaderByWriterId(const Guid_t &guid) const
{
  for (uint8_t i = 0; i < m_numReaders; ++i)
  {
    if (m_readers[i]->knowWriterId(guid))
    {
      return m_readers[i];
    }
  }
  return nullptr;
}

// 二つある？
rtps::Writer *
Participant::getMatchingWriter(const TopicData &readerTopicData) const
{
  // readerTopicDataのtype_nameとtopic_nameを表示
  PARTICIPANT_LOG("[getMatchingWriter] Matching writer topic_name:%s | type_name:%s | reliabilityKind:%d\n ", readerTopicData.topicName, readerTopicData.typeName, readerTopicData.reliabilityKind);

  for (uint8_t i = 0; i < m_numWriters; ++i)
  {
    // マッチング回数を比較
    PARTICIPANT_LOG("[getMatchingWriter] Matching writer [num=%d] topic_name:%s | type_name:%s | reliabilityKind:%d \n ", i, m_writers[i]->m_attributes.topicName, m_writers[i]->m_attributes.typeName, m_writers[i]->m_attributes.reliabilityKind);

    if (m_writers[i]->m_attributes.matchesTopicOf(readerTopicData) &&
        (readerTopicData.reliabilityKind == ReliabilityKind_t::BEST_EFFORT ||
         m_writers[i]->m_attributes.reliabilityKind ==
             ReliabilityKind_t::RELIABLE))
    {
      return m_writers[i];
    }
  }
  return nullptr;
}

// 正常に動作
rtps::Reader *
Participant::getMatchingReader(const TopicData &writerTopicData) const
{
  for (uint8_t i = 0; i < m_numReaders; ++i)
  {
    if (m_readers[i]->m_attributes.matchesTopicOf(writerTopicData) &&
        (writerTopicData.reliabilityKind == ReliabilityKind_t::RELIABLE ||
         m_readers[i]->m_attributes.reliabilityKind ==
             ReliabilityKind_t::BEST_EFFORT))
    {
      return m_readers[i];
    }
  }
  return nullptr;
}

// nullptrを返す うまくwriterとremote readerをマッチングできていない
rtps::Writer *Participant::getMatchingWriter(
    const TopicDataCompressed &readerTopicData) const
{
  for (uint8_t i = 0; i < m_numWriters; ++i)
  {
    if (readerTopicData.matchesTopicOf(m_writers[i]->m_attributes) &&
        (readerTopicData.reliabilityKind == ReliabilityKind_t::BEST_EFFORT ||
         m_writers[i]->m_attributes.reliabilityKind ==
             ReliabilityKind_t::RELIABLE))
    {
      return m_writers[i];
    }
  }
  return nullptr;
}

rtps::Reader *Participant::getMatchingReader(
    const TopicDataCompressed &writerTopicData) const
{
  for (uint8_t i = 0; i < m_numReaders; ++i)
  {
    if (writerTopicData.matchesTopicOf(m_readers[i]->m_attributes) &&
        (writerTopicData.reliabilityKind == ReliabilityKind_t::RELIABLE ||
         m_readers[i]->m_attributes.reliabilityKind ==
             ReliabilityKind_t::BEST_EFFORT))
    {
      return m_readers[i];
    }
  }
  return nullptr;
}

bool Participant::addNewRemoteParticipant(
    const ParticipantProxyData &remotePart)
{
  Lock lock{m_mutex};
  return m_remoteParticipants.add(remotePart);
}

bool Participant::removeRemoteParticipant(const GuidPrefix_t &prefix)
{
  auto isElementToRemove = [&](const ParticipantProxyData &proxy)
  {
    return proxy.m_guid.prefix == prefix;
  };
  auto thunk = [](void *arg, const ParticipantProxyData &value)
  {
    return (*static_cast<decltype(isElementToRemove) *>(arg))(value);
  };
  removeAllEntitiesOfParticipant(prefix);
  m_sedpAgent.removeUnmatchedEntitiesOfParticipant(prefix);
  return m_remoteParticipants.remove(thunk, &isElementToRemove);
}

void Participant::removeAllEntitiesOfParticipant(const GuidPrefix_t &prefix)
{
  for (auto i = 0; i < m_numWriters; i++)
  {
    m_writers[i]->removeReaderOfParticipant(prefix);
  }

  for (auto i = 0; i < m_numReaders; i++)
  {
    m_readers[i]->removeWriterOfParticipant(prefix);
  }
}

const rtps::ParticipantProxyData *
Participant::findRemoteParticipant(const GuidPrefix_t &prefix)
{
  auto isElementToFind = [&](const ParticipantProxyData &proxy)
  {
    return proxy.m_guid.prefix == prefix;
  };
  auto thunk = [](void *arg, const ParticipantProxyData &value)
  {
    return (*static_cast<decltype(isElementToFind) *>(arg))(value);
  };
  Lock lock{m_mutex};
  return m_remoteParticipants.find(thunk, &isElementToFind);
}

void Participant::refreshRemoteParticipantLiveliness(
    const GuidPrefix_t &prefix)
{
  auto isElementToFind = [&](const ParticipantProxyData &proxy)
  {
    return proxy.m_guid.prefix == prefix;
  };
  auto thunk = [](void *arg, const ParticipantProxyData &value)
  {
    return (*static_cast<decltype(isElementToFind) *>(arg))(value);
  };
  Lock lock{m_mutex};
  auto remoteParticipant = m_remoteParticipants.find(thunk, &isElementToFind);
  remoteParticipant->onAliveSignal();
}

bool Participant::hasReaderWithMulticastLocator(ip4_addr_t address)
{
  for (uint8_t i = 0; i < m_numReaders; i++)
  {
    if (m_readers[i]->m_attributes.multicastLocator.isSameAddress(&address))
    {
      return true;
    }
  }
  return false;
}

uint32_t Participant::getRemoteParticipantCount()
{
  Lock lock{m_mutex};
  return m_remoteParticipants.getNumElements();
}

rtps::MessageReceiver *Participant::getMessageReceiver() { return &m_receiver; }

void Participant::addHeartbeat(GuidPrefix_t sourceGuidPrefix)
{
  Lock lock{m_mutex};
  for (auto &remote : m_remoteParticipants)
  {
    if (remote.m_guid.prefix == sourceGuidPrefix)
    {
      remote.onAliveSignal();
      break;
    }
  }
}

bool Participant::checkAndResetHeartbeats()
{
  Lock lock{m_mutex};
  PARTICIPANT_LOG("Have %u remote participants\n",
                  (unsigned int)m_remoteParticipants.getNumElements());
  PARTICIPANT_LOG(
      "Unmatched remote writers/readers, %u / %u\n",
      static_cast<unsigned int>(m_sedpAgent.getNumRemoteUnmatchedWriters()),
      static_cast<unsigned int>(m_sedpAgent.getNumRemoteUnmatchedReaders()));
  for (auto &remote : m_remoteParticipants)
  {
    PARTICIPANT_LOG("remote participant age = %u\n",
                    (unsigned int)remote.getAliveSignalAgeInMilliseconds());
    if (remote.isAlive())
    {
      PARTICIPANT_LOG("remote participant is alive\n");
      continue;
    }
    PARTICIPANT_LOG("removing remote participant\n");
    bool success = removeRemoteParticipant(remote.m_guid.prefix);
    if (!success)
    {
      return false;
    }
  }
  return true;
}

rtps::SPDPAgent &Participant::getSPDPAgent() { return m_spdpAgent; }

void Participant::addBuiltInEndpoints(BuiltInEndpoints &endpoints)
{
  m_hasBuilInEndpoints = true;
  m_spdpAgent.init(*this, endpoints);
  m_sedpAgent.init(*this, endpoints);

  // This needs to be done after initializing the agents
  addWriter(endpoints.spdpWriter);
  addReader(endpoints.spdpReader);
  addWriter(endpoints.sedpPubWriter);
  addReader(endpoints.sedpPubReader);
  addWriter(endpoints.sedpSubWriter);
  addReader(endpoints.sedpSubReader);
}

void Participant::refreshLocalLocators()
{
  const FullLengthLocator userLocator =
      getUserUnicastLocator(m_participantId);

  for (uint8_t i = 0; i < m_numWriters; ++i)
  {
    const EntityKind_t kind =
        m_writers[i]->m_attributes.endpointGuid.entityId.entityKind;
    if (kind != EntityKind_t::BUILD_IN_WRITER_WITH_KEY &&
        kind != EntityKind_t::BUILD_IN_WRITER_WITHOUT_KEY)
    {
      m_writers[i]->m_attributes.unicastLocator = userLocator;
      m_sedpAgent.addWriter(*m_writers[i]);
    }
  }

  for (uint8_t i = 0; i < m_numReaders; ++i)
  {
    const EntityKind_t kind =
        m_readers[i]->m_attributes.endpointGuid.entityId.entityKind;
    if (kind != EntityKind_t::BUILD_IN_READER_WITH_KEY &&
        kind != EntityKind_t::BUILD_IN_READER_WITHOUT_KEY)
    {
      m_readers[i]->m_attributes.unicastLocator = userLocator;
      m_sedpAgent.addReader(*m_readers[i]);
    }
  }
}

void Participant::sendPreemptiveAckNacks()
{
  /* Readers are added during initialization and never removed, so the list
   * itself needs no lock. Each StatefulReader takes its own proxy mutex and
   * then the lwIP core lock inside sendPacket, the same order as the receive
   * path. */
  for (uint8_t i = 0; i < m_numReaders; ++i)
  {
    m_readers[i]->sendPreemptiveAckNacks();
  }
}

void Participant::newMessage(const uint8_t *data, DataSize_t size)
{
  m_receiver.processMessage(data, size);
}
