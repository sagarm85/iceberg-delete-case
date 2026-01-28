/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.connect.channel;

import static java.util.stream.Collectors.groupingBy;

import java.time.OffsetDateTime;
import java.util.Comparator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class CommitState {
  private static final Logger LOG = LoggerFactory.getLogger(CommitState.class);

  private final List<Envelope> commitBuffer = Lists.newArrayList();
  private final List<DataComplete> readyBuffer = Lists.newArrayList();
  private long startTime;
  private UUID currentCommitId;
  private final IcebergSinkConfig config;

  CommitState(IcebergSinkConfig config) {
    this.config = config;
  }

  void addResponse(Envelope envelope) {
    commitBuffer.add(envelope);
    if (!isCommitInProgress()) {
      DataWritten dataWritten = (DataWritten) envelope.event().payload();
      LOG.warn(
          "Received commit response when no commit in progress, this can happen during recovery. Commit ID: {}",
          dataWritten.commitId());
    }
  }

  void addReady(Envelope envelope) {
    DataComplete dataComplete = (DataComplete) envelope.event().payload();
    readyBuffer.add(dataComplete);
    if (!isCommitInProgress()) {
      LOG.warn(
          "Received commit ready when no commit in progress, this can happen during recovery. Commit ID: {}",
          dataComplete.commitId());
    }
  }

  UUID currentCommitId() {
    return currentCommitId;
  }

  boolean isCommitInProgress() {
    return currentCommitId != null;
  }

  boolean isCommitIntervalReached() {
    if (startTime == 0) {
      startTime = System.currentTimeMillis();
    }

    return (!isCommitInProgress()
        && System.currentTimeMillis() - startTime >= config.commitIntervalMs());
  }

  void startNewCommit() {
    currentCommitId = UUID.randomUUID();
    startTime = System.currentTimeMillis();
  }

  void endCurrentCommit() {
    readyBuffer.clear();
    currentCommitId = null;
  }

  void clearResponses() {
    LOG.info("Clearing commit buffer");
    commitBuffer.clear();
  }

  boolean isCommitTimedOut() {
    if (!isCommitInProgress()) {
      return false;
    }

    if (System.currentTimeMillis() - startTime > config.commitTimeoutMs()) {
      LOG.info("Commit timeout reached. Commit ID: {}", currentCommitId);
      return true;
    }
    return false;
  }

  boolean isCommitReady(int expectedPartitionCount) {
    if (!isCommitInProgress()) {
      return false;
    }

    int receivedPartitionCount =
        readyBuffer.stream()
            .filter(payload -> payload.commitId().equals(currentCommitId))
            .mapToInt(payload -> payload.assignments().size())
            .sum();

    if (receivedPartitionCount >= expectedPartitionCount) {
      LOG.info(
          "Commit {} ready, received responses for all {} partitions",
          currentCommitId,
          receivedPartitionCount);
      return true;
    }

    LOG.info(
        "Commit {} not ready, received responses for {} of {} partitions, waiting for more",
        currentCommitId,
        receivedPartitionCount,
        expectedPartitionCount);

    return false;
  }

  /**
   * Tokenize the input envelope list when we get an envelope with an Equality Delete File. This
   * will make sure that one commit will have at max one Envelope with Equality Delete. Used to
   * handle iceberg commit issues arising from multiple envelopes having CDC records of the same
   * original record.If an equality delete in Envelope E1 has a corresponding Insert record in E0 we
   * don't want them to be part of same commit because in Iceberg, an Equality delete D1's range for
   * finding insert records is commits which are strictly earlier than the commit of D1.
   *
   * @param list Envelope List
   * @return List of Envelope Lists
   */
  public List<List<Envelope>> tokenize(List<Envelope> list) {
    List<List<Envelope>> tokenized = Lists.newArrayList();
    @SuppressWarnings("JdkObsolete")
    List<Envelope> tempList = new LinkedList<>();
    list.forEach(
        envelope -> {
          boolean checkEqualityDeletes =
              ((DataWritten) envelope.event().payload())
                  .deleteFiles().stream()
                      .anyMatch(x -> x.content() == FileContent.EQUALITY_DELETES);
          if (checkEqualityDeletes) {
            // create a list containing only one envelope having eq delete files
            if (!tempList.isEmpty()) {
              tokenized.add(List.copyOf(tempList));
              tempList.clear();
            }
            tempList.add(envelope);
            tokenized.add(List.copyOf(tempList));
            tempList.clear();
            return;
          }
          tempList.add(envelope);
        });
    if (!tempList.isEmpty()) {
      tokenized.add(List.copyOf(tempList));
    }
    return tokenized;
  }

  public Map<TableReference, List<List<Envelope>>> tableCommitMap() {
    Map<TableReference, List<Envelope>> tempCommitMap =
        commitBuffer.stream()
            .collect(
                groupingBy(
                    envelope -> ((DataWritten) envelope.event().payload()).tableReference()));

    Map<TableReference, List<List<Envelope>>> commitMap = Maps.newHashMap();
    tempCommitMap.forEach((k, v) -> commitMap.put(k, tokenize(v)));
    return commitMap;
  }

  OffsetDateTime validThroughTs(boolean partialCommit) {
    boolean hasValidThroughTs =
        !partialCommit
            && readyBuffer.stream()
                .flatMap(event -> event.assignments().stream())
                .allMatch(offset -> offset.timestamp() != null);

    OffsetDateTime result;
    if (hasValidThroughTs) {
      result =
          readyBuffer.stream()
              .flatMap(event -> event.assignments().stream())
              .map(TopicPartitionOffset::timestamp)
              .min(Comparator.naturalOrder())
              .orElse(null);
    } else {
      result = null;
    }
    return result;
  }
}
